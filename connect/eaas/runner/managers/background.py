#
# This file is part of the CloudBlue Connect EaaS Extension Runner.
#
# Copyright (c) 2025 CloudBlue. All Rights Reserved.
#
import asyncio
import logging
import time
import traceback

from connect.client import (
    AsyncConnectClient,
)
from connect.client.models import (
    AsyncResource,
)
from connect.eaas.core.enums import (
    ResultType,
)
from connect.eaas.core.proto import (
    Task,
    TaskOutput,
)
from connect.eaas.core.responses import (
    BackgroundResponse,
)
from connect.eaas.runner.managers.base import (
    TasksManagerBase,
)


logger = logging.getLogger(__name__)


class BackgroundTasksManager(TasksManagerBase):

    def get_method_name(self, task_data, argument):
        return self.handler.events[task_data.input.event_type]['method']

    def send_skip_response(self, data, output):
        future = asyncio.Future()
        future.set_result(BackgroundResponse.skip(output))
        asyncio.create_task(self.enqueue_result(data, future))

    def send_transient_error_response(self, data, output):
        """
        Reschedule the task with a long countdown instead of returning RETRY,
        so a Connect outage longer than the backend retry window does not
        leave the object without an active task.
        """
        response = BackgroundResponse.reschedule(
            countdown=self.config.get_transient_error_reschedule_countdown(),
        )
        # Log the countdown of the response: BackgroundResponse raises values below 30.
        logger.warning(
            f'Connect API unavailable for task {data.options.task_id}, '
            f'rescheduling in {response.countdown}s '
            f'(status_code: {output.status_code}, error_code: {output.error_code})',
        )
        future = asyncio.Future()
        future.set_result(response)
        # Same fire-and-forget pattern as send_skip_response: the future is already resolved.
        asyncio.create_task(self.enqueue_result(data, future))  # NOSONAR

    async def get_argument(self, task_data):
        """
        Get the request object through the Connect public API
        related to the task that need processing.
        """
        client = self.client
        if task_data.options.api_key:
            client = self._task_api_key_clients.setdefault(
                task_data.options.api_key,
                AsyncConnectClient(
                    task_data.options.api_key,
                    endpoint=self.config.get_api_url(),
                    use_specs=False,
                    default_headers=self.config.get_user_agent(),
                ),
            )
        object_exists = await self.filter_collection_by_event_definition(
            client,
            task_data,
        )
        if not object_exists:
            return

        definition = self.config.event_definitions[task_data.input.event_type]
        url = definition.api_resource_endpoint.format(pk=task_data.input.object_id)
        resource = AsyncResource(client, url)

        return await resource.get()

    async def build_response(self, task_data, future):
        """
        Wait for a background task to be completed and then build the task result message.
        """
        result_message = Task(**task_data.dict())
        result = None
        try:
            begin_ts = time.monotonic()
            result = await asyncio.wait_for(
                future,
                timeout=self.config.get_timeout('background'),
            )
            result_message.output = TaskOutput(result=result.status)
            result_message.output.runtime = time.monotonic() - begin_ts
            logger.info(
                f'background task {task_data.options.task_id} result: {result.status}, took:'
                f' {result_message.output.runtime}',
            )
            if result.status in (ResultType.SKIP, ResultType.FAIL):
                result_message.output.message = result.output

            if result.status == ResultType.RESCHEDULE:
                result_message.output.countdown = result.countdown
        except Exception as e:
            self.log_exception(task_data, e)
            result_message.output = TaskOutput(result=ResultType.RETRY)
            result_message.output.message = traceback.format_exc()[:4000]

        return result_message
