"""
Content processing worker for executing pipeline tasks.

This module implements the ContentProcessingWorker that:
- Listens to the task queue for content processing tasks
- Executes pipelines on content (each task once: a task received again while another worker runs it,
  or after its execution completed, is not run again)
- Reports execution status back to Cosmos DB
- Completes or releases the idempotency claims of the task's input keys when the run ends
"""

import asyncio
from datetime import datetime, timezone
import logging
import multiprocessing as mp
import signal
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from pathlib import Path
from typing import List, Optional

from azure.identity import ChainedTokenCredential
from azure.cosmos import CosmosClient
from azure.cosmos import exceptions as cosmos_exceptions

from contentflow.pipeline import PipelineExecutor
from contentflow.models import Content, ContentIdentifier
from contentflow.pipeline import PipelineResult
from contentflow.utils import get_azure_credential, make_safe_json

from app.idempotency import DEFAULT_RETENTION_SECONDS, IdempotencyStore
from app.models import ContentProcessingTask
from app.queue_client import TaskQueueClient
from app.settings import WorkerSettings

logger = logging.getLogger("contentflow.worker.processing_worker")


def _starts_conditional_edge(pipeline_def: dict, executor_id: str) -> bool:
    """Whether an edge that starts at the executor lists target objects (a conditional edge)."""
    for edge in pipeline_def.get('edges') or []:
        if edge.get('from') != executor_id:
            continue
        to = edge.get('to')
        if any(isinstance(target, dict) for target in (to if isinstance(to, list) else [to])):
            return True
    return False


class ContentProcessingWorker:
    """
    Worker process for executing content processing tasks.
    
    This worker:
    1. Polls the task queue for ContentProcessingTask messages
    2. Loads pipeline configuration from Cosmos DB
    3. Executes the pipeline on the content
    4. Updates execution status in Cosmos DB
    5. Deletes the message from queue on success
    """
    
    def __init__(
        self,
        worker_id: int,
        settings: WorkerSettings,
        stop_event
    ):
        """
        Initialize the content processing worker.
        
        Args:
            worker_id: Unique worker identifier
            settings: Worker configuration settings
            stop_event: Multiprocessing event for graceful shutdown
        """
        self.worker_id = worker_id
        self.settings = settings
        self.stop_event = stop_event
        self.name = f"ContentProcessingWorker-{worker_id}"
        
        # Azure clients (initialized in run)
        self.credential: Optional[ChainedTokenCredential] = None
        self.queue_client: Optional[TaskQueueClient] = None
        self.cosmos_client: Optional[CosmosClient] = None
        self._idempotency: Optional[IdempotencyStore] = None
        
        logger.info(f"Initialized {self.name}")
    
    def run(self):
        """Main worker loop"""
        logger.info(f"{self.name} starting...")
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        try:
            # Initialize Azure clients
            self._initialize_clients()
            
            # Main processing loop
            logger.info(f"{self.name} entering main processing loop")
            
            while not self.stop_event.is_set():
                try:
                    self._process_batch()
                    
                    # Sleep between polls
                    if not self.stop_event.is_set():
                        time.sleep(self.settings.QUEUE_POLL_INTERVAL_SECONDS)
                        
                except Exception as e:
                    logger.error(f"{self.name} error in processing loop: {e}")
                    logger.error(traceback.format_exc())
                    time.sleep(5)  # Back off on error
                    
        except KeyboardInterrupt:
            logger.info(f"{self.name} received interrupt signal")
        except Exception as e:
            logger.error(f"{self.name} fatal error: {e}")
            logger.error(traceback.format_exc())
        finally:
            logger.info(f"{self.name} shutting down...")
    
    def _initialize_clients(self):
        """Initialize Azure clients"""
        logger.info(f"{self.name} initializing Azure clients...")
        
        # Initialize credential
        self.credential = get_azure_credential()
        
        # Initialize queue client
        self.queue_client = TaskQueueClient(
            queue_url=self.settings.STORAGE_ACCOUNT_WORKER_QUEUE_URL,
            queue_name=self.settings.STORAGE_WORKER_QUEUE_NAME,
            credential=self.credential
        )
        
        # Initialize Cosmos DB client
        self.cosmos_client = CosmosClient(
            url=self.settings.COSMOS_DB_ENDPOINT,
            credential=self.credential
        )
        
        logger.info(f"{self.name} clients initialized")
    
    def _process_batch(self):
        """Process a batch of messages from the queue"""
        try:
            # Receive messages
            logger.debug(f"{self.name} polling for messages... will retrieve up to {self.settings.QUEUE_MAX_MESSAGES} messages.")
            
            messages = self.queue_client.receive_messages(
                max_messages=self.settings.QUEUE_MAX_MESSAGES,
                visibility_timeout=self.settings.QUEUE_VISIBILITY_TIMEOUT_SECONDS
            )
            
            if not messages:
                logger.debug(f"{self.name} no messages in queue")
                return
            
            logger.debug(f"{self.name} received {len(messages)} messages")
            
            # Process each message
            for message in messages:
                if self.stop_event.is_set():
                    break
                    
                try:
                    self._process_message(message)
                except Exception as e:
                    logger.error(f"{self.name} failed to process message {message.id}: {e}")
                    logger.error(traceback.format_exc())
                    # Message will become visible again after timeout
                    
        except Exception as e:
            logger.error(f"{self.name} error receiving messages: {e}")
            logger.error(traceback.format_exc())
    
    def _process_message(self, message):
        """Process a single message"""
        logger.debug(f"{self.name} processing message {message.id}")
        
        try:
            # Parse message
            task_type, payload = self.queue_client.parse_message(message)
            logger.debug(f"{self.name} parsed message {message.id} with task type {task_type}")
            
            # Only process content processing tasks
            if task_type.value != "content_processing":
                logger.warning(f"{self.name} received non-processing task: {task_type}")
                # self.queue_client.delete_message(message)
                return
            
            # Create task object
            task = ContentProcessingTask(**payload)
            
            # The tasks of a batch run one after another, so a later one may have become visible again and been
            # received by another worker: renew the message first, and leave it when it is no longer ours
            if not self._renew_visibility(message):
                logger.info(f"{self.name} task {task.task_id} is being handled by another worker; skipping it")
                return
            
            # A task received again after its execution completed (for example after a lost delete) is not run twice
            if self._execution_completed(task.execution_id):
                logger.info(f"{self.name} execution {task.execution_id} already completed; removing task {task.task_id}")
                self.queue_client.delete_message(message)
                return
            
            # Check retry count
            if task.retry_count >= task.max_retries:
                logger.error(f"{self.name} task {task.task_id} exceeded max retries")
                self._update_execution_status(execution_id=task.execution_id, 
                                              status="failed", 
                                              error="Max retries exceeded")
                self._release_claims(task)
                self.queue_client.delete_message(message)
                return
            
            # Execute task, keeping the message invisible to other workers while it runs
            with self._keep_invisible(message):
                success = self._execute_task(task)
            
            # Delete message on success
            if success:
                self.queue_client.delete_message(message)
                logger.debug(f"{self.name} completed message {message.id}")
            else:
                logger.warning(f"{self.name} task failed, will retry")
                # Message will become visible again after timeout
                
        except Exception as e:
            logger.error(f"{self.name} error processing message {message.id}: {e}")
            logger.exception(e)
            raise
    
    def _execute_task(self, task: ContentProcessingTask) -> bool:
        """
        Execute a content processing task.
        
        Args:
            task: ContentProcessingTask to execute
            
        Returns:
            True if successful (completed or failed), False if an exception occurred that was not handled
        """
        logger.debug(f"{self.name} executing task '{task.task_id}', with execution id '{task.execution_id}' for pipeline '{task.pipeline_name}'")
        
        try:
            # Update execution status to running
            self._update_execution_status(execution_id=task.execution_id, status="running")
            
            # Get pipeline from Cosmos DB
            pipeline_config = self._get_pipeline(task.pipeline_id)
            if not pipeline_config:
                logger.error(f"{self.name} pipeline not found: {task.pipeline_id}")
                self._update_execution_status(execution_id=task.execution_id, status="failed", error="Pipeline not found")
                self._release_claims(task)
                return True
            
            # verify input content
            content = task.content
            if not content or len(content) == 0:
                logger.error(f"{self.name} no input content for task {task.task_id}")
                self._update_execution_status(execution_id=task.execution_id, status="failed", error="No input content")
                self._release_claims(task)
                return True
            
            # Execute pipeline synchronously (using asyncio.run)
            result = self._run_pipeline(pipeline_config, content, task)
            
            if result and result.status == "completed":
                self._update_execution_status(execution_id=task.execution_id, status="completed")
                self._complete_claims(task)
                should_save_output = self._get_vault_should_save_output(task.vault_id)
                try:
                    self._save_execution_output(task.execution_id, result, should_save_output)
                except cosmos_exceptions.CosmosHttpResponseError as ce:
                    # check if it's due to request entity too large
                    if ce.status_code == 413:
                        
                        logger.warning(f"Result too large to store for execution {task.execution_id}, skipping event data storage.")
                        
                        # update the data field in each content item to indicate data too large
                        if isinstance(result.content, list):
                            for c in result.content:
                                c.data = {"data": "Output data too large to store in Cosmos DB. View output saved by output executor(s)."}
                            self._save_execution_output(task.execution_id, result, should_save_output)
                        else:
                            result.content.data = {"data": "Output data too large to store in Cosmos DB. View output saved by output executor(s)."}
                            self._save_execution_output(task.execution_id, result, should_save_output)
                    
                    else:
                        logger.error(f"Failed to add result to execution {task.execution_id}: {ce}", exc_info=True)
                        raise ce
                
                logger.debug(f"{self.name} task {task.task_id} completed successfully")
                return True
            elif result and result.status == "failed":
                logger.error(f"{self.name} task {task.task_id} failed during execution: {result.error}")
                self._update_execution_status(execution_id=task.execution_id, status="failed", error=result.error)
                self._release_claims(task)
                self._save_execution_output(task.execution_id, result, should_save_output=False)
                return True
            else:
                self._update_execution_status(execution_id=task.execution_id, status=result.status, error="Pipeline execution has unknown status")
                self._release_claims(task)
                return True
                
        except Exception as e:
            logger.error(f"{self.name} error executing task {task.task_id}: {e}")
            logger.exception(e)
            self._update_execution_status(task.execution_id, "failed", error=str(e))
            return False
    
    def _run_pipeline(self, pipeline_config: dict, content: List[Content], task: ContentProcessingTask) -> PipelineResult:
        """Run pipeline execution"""
        try:
            # Load pipeline executor
            import yaml
            
            # Parse the YAML
            _parsed_pipeline_config = yaml.safe_load(pipeline_config["yaml"])
            
            # If an input executor was already executed, remove it from the pipeline
            if task.executed_input_executor:
                logger.debug(f"{self.name} excluding already-executed input executor: {task.executed_input_executor}")
                _parsed_pipeline_config = self._exclude_executor(_parsed_pipeline_config, task.executed_input_executor)
            
            
            pipeline_definition = _parsed_pipeline_config.get('pipeline', _parsed_pipeline_config)
            
            # Create pipeline executor
            async def execute():
                async with PipelineExecutor.from_pipeline_definition_dict(
                    pipeline_definition=pipeline_definition
                ) as pipeline_executor:
                    
                    # Execute
                    return await pipeline_executor.execute(content)
            
            # Run async pipeline
            result = asyncio.run(execute())
            
            logger.debug(f"{self.name} pipeline execution result: {result.status}")
            return result
                
        except Exception as e:
            logger.error(f"{self.name} pipeline execution error: {e}")
            logger.exception(e)
            raise e
    
    def _exclude_executor(self, config: dict, executor_id: str) -> dict:
        """
        Exclude a specific executor from the pipeline configuration.
        
        Args:
            config: Pipeline configuration
            executor_id: ID of executor to exclude
            
        Returns:
            Modified configuration with executor removed. An executor that starts a
            conditional edge is kept as a pass-through step with its edges instead:
            removing the edge would drop the routing conditions (a single target
            would then receive every item, several would leave the graph disconnected).
        """
        try:
            # Get pipeline definition
            pipeline_def = config.get('pipeline', config)
            
            if _starts_conditional_edge(pipeline_def, executor_id):
                pipeline_def['executors'] = [
                    {'id': executor_id, 'type': 'pass_through', 'settings': {}}
                    if ex.get('id') == executor_id else ex
                    for ex in pipeline_def.get('executors', [])
                ]
                logger.info(
                    f"{self.name} replaced executor {executor_id} with a pass_through step "
                    "to keep its conditional edge"
                )
                return config
            
            # Remove executor from executors list
            if 'executors' in pipeline_def:
                executors = pipeline_def['executors']
                pipeline_def['executors'] = [
                    ex for ex in executors 
                    if ex.get('id') != executor_id
                ]
                logger.info(f"{self.name} removed executor {executor_id} from pipeline")
            
            # Remove executor from execution_sequence if present
            if 'execution_sequence' in pipeline_def:
                sequence = pipeline_def['execution_sequence']
                if executor_id in sequence:
                    pipeline_def['execution_sequence'] = [
                        ex_id for ex_id in sequence 
                        if ex_id != executor_id
                    ]
                    logger.info(f"{self.name} removed {executor_id} from execution_sequence")
            
            # Remove executor from edges if present
            if 'edges' in pipeline_def:
                edges = pipeline_def['edges']
                pipeline_def['edges'] = [
                    edge for edge in edges
                    if edge.get('from') != executor_id and edge.get('to') != executor_id
                ]
                logger.info(f"{self.name} removed edges involving {executor_id}")
            
            return config
            
        except Exception as e:
            logger.error(f"{self.name} error excluding executor: {e}")
            return config
    
    def _get_pipeline(self, pipeline_id: str) -> Optional[dict]:
        """Get pipeline configuration from Cosmos DB"""
        try:
            database = self.cosmos_client.get_database_client(self.settings.COSMOS_DB_NAME)
            container = database.get_container_client(self.settings.COSMOS_DB_CONTAINER_PIPELINES)
            
            pipeline = container.read_item(item=pipeline_id, partition_key=pipeline_id)
            return pipeline
            
        except Exception as e:
            logger.error(f"{self.name} error reading pipeline {pipeline_id}: {e}")
            return None
    
    def _update_execution_status(self, execution_id: str, status: str, error: Optional[str] = None):
        """Update execution status in Cosmos DB"""
        try:
            database = self.cosmos_client.get_database_client(self.settings.COSMOS_DB_NAME)
            container = database.get_container_client(self.settings.COSMOS_DB_CONTAINER_VAULT_EXECUTIONS)
            
            # Read current execution
            execution = container.read_item(item=execution_id, partition_key=execution_id)
            
            logger.debug(f"{self.name}: Retrieved execution {execution_id}. Current execution status: {execution.get('status')}")
            
            # Update status
            execution["status"] = status
            if status == "running":
                execution["started_at"] = datetime.now(timezone.utc).isoformat()
                execution["status_message"] = "Execution is running"
            elif status in ["completed", "failed"]:
                execution["completed_at"] = datetime.now(timezone.utc).isoformat()
                execution["status_message"] = f"Execution {status}"
                
            if error:
                execution["error"] = error
                execution["status_message"] = f"Execution failed. View error details."
            
            execution["processing_worker_id"] = self.name
            execution['updated_at'] = datetime.now(timezone.utc).isoformat()
            
            # Update in Cosmos DB
            container.upsert_item(execution)
            
            logger.debug(f"{self.name} updated execution {execution_id} status to {status}")
            
        except Exception as e:
            logger.error(f"{self.name} error updating execution {execution_id}. Error: {e}")
            logger.exception(e)
    
    def _save_execution_output(self, execution_id: str, result: PipelineResult, should_save_output: bool = False):
        """Save execution output to Cosmos DB"""
        try:
            database = self.cosmos_client.get_database_client(self.settings.COSMOS_DB_NAME)
            container = database.get_container_client(self.settings.COSMOS_DB_CONTAINER_VAULT_EXECUTIONS)
            
            # Read current execution
            execution = container.read_item(item=execution_id, partition_key=execution_id)
            
            # Save output
            if result.content is not None:
                if should_save_output:
                    if isinstance(result.content, list):
                        execution["content"] = [make_safe_json(c) for c in result.content]
                    else:
                        execution["content"] = make_safe_json(result.content)
                                        
                else:
                    # Only save content identifiers and execution metadata
                    if isinstance(result.content, list):
                        execution["content"] = [c.id.model_dump() for c in result.content]
                    else:
                        execution["content"] = result.content.id.model_dump()
                        
                execution["number_of_items"] = len(result.content) if isinstance(result.content, list) else 1
            
            execution['updated_at'] = datetime.now(timezone.utc).isoformat()
            
            # Update in Cosmos DB
            container.upsert_item(execution)
            
            logger.debug(f"{self.name} saved output for execution {execution_id}")
        
        except Exception as e:
            logger.error(f"{self.name} error saving execution output: {e}")
            raise e
    
    def _get_vault_should_save_output(self, vault_id: str) -> bool:
        """Get whether the vault is configured to save execution output"""
        
        if not vault_id:
            return False
        
        try:
            database = self.cosmos_client.get_database_client(self.settings.COSMOS_DB_NAME)
            container = database.get_container_client(self.settings.COSMOS_DB_CONTAINER_VAULTS)
            
            # Read current execution
            vault = container.read_item(item=vault_id, partition_key=vault_id)
            
            return vault.get("save_execution_output", False)
        
        except Exception as e:
            logger.error(f"{self.name} error getting vault save output flag: {e}")
        
        return False
    
    # ------------------------------------------------------------------
    # Running each task once
    # ------------------------------------------------------------------
    
    def _renew_visibility(self, message) -> bool:
        """Extend the message's visibility timeout; False when it is gone or received by another worker."""
        try:
            updated = self.queue_client.update_message_visibility(
                message, self.settings.QUEUE_VISIBILITY_TIMEOUT_SECONDS
            )
            message.pop_receipt = updated.pop_receipt
            return True
        except Exception as e:
            logger.warning(f"{self.name} could not renew message {message.id}: {type(e).__name__}")
            return False
    
    @contextmanager
    def _keep_invisible(self, message):
        """Renew the message's visibility in the background while the block runs."""
        interval = max(1, self.settings.QUEUE_VISIBILITY_TIMEOUT_SECONDS // 3)
        stop = threading.Event()
        
        def renew():
            while not stop.wait(interval):
                if not self._renew_visibility(message):
                    logger.warning(f"{self.name} lost message {message.id} while its task runs; it may run again")
                    return
        
        thread = threading.Thread(target=renew, name=f"{self.name}-visibility", daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()
    
    def _execution_completed(self, execution_id: str) -> bool:
        """Whether the execution record already says completed (a read error counts as not completed)."""
        try:
            database = self.cosmos_client.get_database_client(self.settings.COSMOS_DB_NAME)
            container = database.get_container_client(self.settings.COSMOS_DB_CONTAINER_VAULT_EXECUTIONS)
            execution = container.read_item(item=execution_id, partition_key=execution_id)
            return execution.get("status") == "completed"
        except Exception as e:
            logger.debug(f"{self.name} could not read execution {execution_id}: {type(e).__name__}")
            return False
    
    def _idempotency_store(self) -> IdempotencyStore:
        if self._idempotency is None:
            self._idempotency = IdempotencyStore.from_settings(self.cosmos_client, self.settings, self.name)
        return self._idempotency
    
    def _complete_claims(self, task: ContentProcessingTask):
        """Remember the task's input keys as processed (no-op for inputs without keys)."""
        if task.idempotency_record_ids:
            self._idempotency_store().complete(
                task.idempotency_record_ids,
                task.execution_id,
                task.idempotency_retention_seconds or DEFAULT_RETENTION_SECONDS,
            )
    
    def _release_claims(self, task: ContentProcessingTask):
        """Release the task's input keys after a failed run, so the same events can be sent again."""
        if task.idempotency_record_ids:
            self._idempotency_store().release(task.idempotency_record_ids, task.execution_id)
        
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"{self.name} received signal {signum}")
        self.stop_event.set()
