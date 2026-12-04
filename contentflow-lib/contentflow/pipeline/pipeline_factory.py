"""
Pipeline factory for creating pipelines from configurations.

This module provides the PipelineFactory class that creates Agent Framework
workflows (pipelines).

Supports both:
1. Pre-configured Executers: Hardcoded executor types (EXECUTOR_TYPES dict)
2. Dynamic: Executor catalog with dynamic class loading (ExecutorRegistry)
"""

import logging
import re
import yaml
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

from agent_framework import Workflow, WorkflowBuilder

from contentflow.utils.secure_condition_evaluator import (
    ComparisonOperator,
    ConditionGroup,
    SecureConditionEvaluator,
)

from ..executors import ExecutorRegistry, ExecutorInstanceConfig
from ._routing import ROUTER_ID_PREFIX, ConditionalRouter, RouteTarget, is_router_id, router_id_for
from ._subworkflow import SubPipelineExecutor

logger = logging.getLogger("contentflow.lib.pipeline.factory")

# Edge types that route items by condition, and the keys a conditional target accepts
CONDITIONAL_EDGE_TYPES = ("conditional", "conditional_parallel")
CONDITIONAL_TARGET_KEYS = ("target", "condition")

class PipelineFactory:
    """
    Factory for creating Agent Framework workflows (pipelines).
    
    This factory provides methods to:
    - Load pipeline configurations from YAML
    - Create pipelines from configurations
    - Build pipeline graphs from executor sequences or edges
    - Support dynamic (catalog) executor loading
    
    Example (Dynamic - executor catalog):
        ```python
        # Create factory with executor catalog
        factory = PipelineFactory.from_config_file(
            "pipeline_config.yaml",
            executor_catalog_path="executor_catalog.yaml"
        )
        
        # Create pipeline (executors loaded dynamically)
        pipeline = await factory.create_pipeline("document_processing")
        ```
    """
    
    def __init__(
        self,
        executor_registry: Optional[ExecutorRegistry] = None
        ):
        """
        Initialize the workflow factory.
        
        Args:
            executor_registry: Registry of executor configurations (for dynamic loading)
        """
        self.executor_registry = executor_registry
        
        # Cache for loaded configurations
        self._pipeline_configs: Dict[str, Dict[str, Any]] = {}
        
        logger.info(
            f"PipelineFactory initialized."
        )
    
    @classmethod
    def from_pipeline_definition_dict(
        cls,
        pipeline_definition: Dict[str, Any],
        executor_catalog_path: Optional[Union[str, Path]] = None
    ) -> "PipelineFactory":
        """
        Create a PipelineFactory from a pipeline definition dictionary.
        
        Pipeline definition dict format:
        ```python
        {
            "name": "document_processing",
            "executors": [
                {
                    "id": "retrieve_content",
                    "type": "content_retriever",
                    "settings": {
                        "container_name": "documents"
                    }
                },
                {
                    "id": "extract_content",
                    "type": "azure_document_intelligence_extractor"
                }
            ],
            "execution_sequence": ["retrieve_content", "extract_content"]
            # or
            "edges": [
                {"from": "retrieve_content", "to": "extract_content"}
            ]
        }
        ```
        
        Args:
            pipeline_definition: Dict with pipeline definition
            executor_catalog_path: Optional path to executor catalog YAML.
                                   If provided, enables dynamic executor loading.
            
        Returns:
            Configured PipelineFactory instance
        """
        logger.info(f"Creating PipelineFactory from config dict.")
        
        # Create executor registry if catalog provided
        executor_registry = None
        
        # Load executor catalog if path provided or use default executor catalog from the library

        if executor_catalog_path:
            executor_registry = ExecutorRegistry.load_from_yaml(str(executor_catalog_path))
            logger.info(
                f"Loaded executor catalog: {len(executor_registry)} executors"
            )
        else:
            executor_registry = ExecutorRegistry.load_default_catalog()
            logger.info(
                f"Loaded default executor catalog: {len(executor_registry)} executors"
            )
        
        factory = cls(
            executor_registry=executor_registry
        )
        
        # Load pipeline workflow configurations
        pipeline_name = pipeline_definition['name']
        factory._pipeline_configs[pipeline_name] = pipeline_definition
            
        logger.info(f"Loaded single pipeline configuration: {pipeline_name}")
        
        return factory
    
    @classmethod
    def from_config_file(
        cls,
        pipeline_config_path: Union[str, Path],
        executor_catalog_path: Optional[Union[str, Path]] = None
    ) -> "PipelineFactory":
        """
        Create a PipelineFactory from a YAML configuration file.
        
        Configuration file format:
        ```yaml
        pipelines:
          - name: document_processing
            executors:
              - id: retrieve_content
                type: content_retriever
                settings:
                  container_name: documents
              
              - id: extract_content
                type: azure_document_intelligence_extractor
            
            execution_sequence: [retrieve_content, extract_content]
        ```
        
        Args:
            pipeline_config_path: Path to YAML configuration file
            executor_catalog_path: Optional path to executor catalog YAML.
                                   If provided, enables dynamic executor loading.
            
        Returns:
            Configured PipelineFactory instance
        """
        logger.info(f"Creating PipelineFactory from config: {pipeline_config_path}")
        
        with open(pipeline_config_path, 'r') as f:
            config_data = yaml.safe_load(f)
        
        # Create executor registry if catalog provided
        executor_registry = None
        
        # Load executor catalog if path provided or use default executor catalog from the library

        if executor_catalog_path:
            executor_registry = ExecutorRegistry.load_from_yaml(str(executor_catalog_path))
            logger.info(
                f"Loaded executor catalog: {len(executor_registry)} executors"
            )
        else:
            executor_registry = ExecutorRegistry.load_default_catalog()
            logger.info(
                f"Loaded default executor catalog: {len(executor_registry)} executors"
            )
        
        factory = cls(
            executor_registry=executor_registry
        )
        
        # Load pipeline workflow configurations
        if 'pipelines' in config_data:
            for pipeline_def in config_data['pipelines']:
                pipeline_name = pipeline_def['name']
                factory._pipeline_configs[pipeline_name] = pipeline_def
            
            logger.info(
                f"Loaded {len(factory._pipeline_configs)} pipeline configurations"
            )

        # Handle when yaml only include a single pipeline definition
        if 'pipeline' in config_data:
            pipeline_def = config_data['pipeline']
            pipeline_name = pipeline_def['name']
            factory._pipeline_configs[pipeline_name] = pipeline_def
            
            logger.info(
                f"Loaded single pipeline configuration: {pipeline_name}"
            )
        
        return factory
    
    async def create_pipeline(
        self,
        pipeline_name: str,
        max_iterations: int = 100
    ) -> Workflow:
        """
        Create a pipeline from configuration.
        
        Note: Returns an agent_framework.Workflow instance (implementation detail).
        The Workflow class from agent_framework is used internally to implement pipelines.
        
        Args:
            pipeline_name: Name of the pipeline to create
            max_iterations: Maximum pipeline iterations
            
        Returns:
            Configured Agent Framework Workflow representing the pipeline (internal implementation)
            
        Raises:
            ValueError: If pipeline not found or configuration is invalid
        """
        if pipeline_name not in self._pipeline_configs:
            raise ValueError(
                f"Pipeline '{pipeline_name}' not found in configurations. "
                f"Available: {list(self._pipeline_configs.keys())}"
            )
        
        pipeline_config = self._pipeline_configs[pipeline_name]
        
        logger.info(f"Creating pipeline: {pipeline_name}")
        
        # Create executor factories (lambdas)
        executor_factories = await self._create_executors(pipeline_config)
        
        # Build pipeline graph using edges if provided, otherwise use execution_sequence
        if 'edges' in pipeline_config:
            pipeline = self._build_pipeline_from_edges(
                pipeline_name=pipeline_name,
                executor_factories=executor_factories,
                edges=pipeline_config['edges'],
                execution_sequence=pipeline_config.get('execution_sequence'),
                max_iterations=max_iterations
            )
        else:
            pipeline = self._build_pipeline_graph(
                pipeline_name=pipeline_name,
                executor_factories=executor_factories,
                execution_sequence=pipeline_config.get('execution_sequence', []),
                max_iterations=max_iterations
            )
        
        logger.info(
            f"Created pipeline '{pipeline_name}' with {len(executor_factories)} executors"
        )
        
        return pipeline
    
    async def _create_subworkflow(
        self,
        subworkflow_name: str,
        max_iterations: int = 100
    ) -> Workflow:
        """
        Create a subworkflow from configuration.
        
        Subworkflows are workflows that can be embedded within other workflows
        using WorkflowExecutor. They follow the same structure as pipelines but
        are intended to be reusable components.
        
        Args:
            subworkflow_name: Name of the subworkflow to create
            max_iterations: Maximum workflow iterations
            
        Returns:
            Configured Workflow instance
            
        Raises:
            ValueError: If subworkflow not found or configuration is invalid
        """
        if subworkflow_name not in self._pipeline_configs:
            raise ValueError(
                f"Subworkflow '{subworkflow_name}' not found in pipelines configuration. "
                f"Available: {list(self._pipeline_configs.keys())}"
            )
        
        subworkflow_config = self._pipeline_configs[subworkflow_name]
        
        logger.info(f"Creating subworkflow: {subworkflow_name}")
        
        # Create executor factories for subworkflow (recursively handles nested subworkflows)
        executor_factories = await self._create_executors(subworkflow_config)
        
        # Build subworkflow graph
        if 'edges' in subworkflow_config:
            subworkflow = self._build_pipeline_from_edges(
                pipeline_name=subworkflow_name,
                executor_factories=executor_factories,
                edges=subworkflow_config['edges'],
                execution_sequence=subworkflow_config.get('execution_sequence', []),
                max_iterations=max_iterations
            )
        else:
            subworkflow = self._build_pipeline_graph(
                pipeline_name=subworkflow_name,
                executor_factories=executor_factories,
                execution_sequence=subworkflow_config.get('execution_sequence', []),
                max_iterations=max_iterations
            )
        
        logger.info(
            f"Created subworkflow '{subworkflow_name}' with {len(executor_factories)} executors"
        )
        
        return subworkflow
    
    async def _create_executors(
        self,
        pipeline_config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Create executor factory functions (lambdas) from pipeline configuration.
        
        Returns lambda expressions that create executor instances when called,
        following the agent-framework pattern for WorkflowBuilder.register_executor().
        
        Supports dynamic (ExecutorRegistry) loading.
        Also handles subworkflow executors by wrapping them in SubPipelineExecutor.
        
        Args:
            pipeline_config: Pipeline configuration dict
            
        Returns:
            Dict mapping executor IDs to lambda functions that create executor instances
        """
        executor_factories = {}
                
        for exec_def in pipeline_config.get('executors', []):
            executor_id = exec_def['id']
            executor_type = exec_def['type']
            
            if is_router_id(executor_id):
                raise ValueError(
                    f"Executor id '{executor_id}' is reserved: ids starting with "
                    f"'{ROUTER_ID_PREFIX}' are used internally for conditional edges"
                )
            
            # Check if this executor references a subworkflow
            # Pattern: type can be 'subworkflow' with a 'workflow' setting
            subworkflow_name = None
            
            # Explicit subworkflow type with workflow setting
            if executor_type == 'subpipeline' and 'pipeline' in exec_def.get('settings', {}):
                subworkflow_name = exec_def['settings']['pipeline']

            # If this is a subworkflow executor, create and wrap it
            if subworkflow_name:
                try:
                    # Pre-create the subworkflow
                    subworkflow = await self._create_subworkflow(
                        subworkflow_name,
                        max_iterations=exec_def.get('settings', {}).get('max_iterations', 100)
                    )
                    
                    # Get allow_direct_output setting (default False)
                    allow_direct_output = exec_def.get('settings', {}).get('allow_direct_output', False)
                    
                    # Create lambda that returns a SubPipelineExecutor wrapping the subworkflow
                    # Use default arguments to capture variables properly in closure
                    executor_factories[executor_id] = lambda sw=subworkflow, eid=executor_id, ado=allow_direct_output: SubPipelineExecutor(
                        sw,
                        id=eid,
                        allow_direct_output=ado
                    )
                    
                    logger.info(
                        f"Created subworkflow executor factory '{executor_id}' "
                        f"(subworkflow: {subworkflow_name}, allow_direct_output: {allow_direct_output})"
                    )
                    
                    continue  # Skip to next executor
                    
                except Exception as e:
                    logger.error(
                        f"Failed to create subworkflow executor factory '{executor_id}' "
                        f"for subworkflow '{subworkflow_name}': {e}"
                    )
                    raise
            
            # Use dynamic loading if enabled and executor registry has the type
            if executor_type in self.executor_registry:
                try:
                    # Capture settings in closure using default arguments
                    settings = exec_def.get('settings', {})
                    
                    executor_enabled = settings.get('enabled', True)
                    if not executor_enabled:
                        logger.info(
                            f"Executor '{executor_id}' is disabled, skipping creation."
                        )
                        continue
                    
                    # Create lambda that instantiates the executor with config
                    def create_executor_factory(i, t, s, r: ExecutorRegistry):
                        return lambda: r.create_executor_instance(
                            executor_id=t,
                            instance_config=ExecutorInstanceConfig(
                                id=i,
                                type=t,
                                settings=s
                            )
                        )
                    
                    executor_factories[executor_id] = create_executor_factory(
                        executor_id, executor_type, settings, self.executor_registry
                    )
                    
                    logger.debug(
                        f"Created executor factory '{executor_id}' "
                        f"(type: {executor_type})"
                    )
                    
                except Exception as e:
                    logger.error(
                        f"Failed to create executor factory '{executor_id}': {e}"
                    )
                    raise
            
            else:
                logger.error(
                    f"Unknown executor type '{executor_type}' for '{executor_id}'. "
                    f"Available in registry: {list(self.executor_registry.list_executor_ids())}. "
                )
                raise ValueError(
                    f"Executor '{executor_id}': type '{executor_type}' not found in registry"
                )
        
        return executor_factories
    
    def _build_pipeline_graph(
        self,
        pipeline_name: str,
        executor_factories: Dict[str, Any],
        execution_sequence: List[str],
        max_iterations: int = 100
    ) -> Workflow:
        """
        Build a workflow graph from execution sequence using executor factories.
        
        Args:
            executor_factories: Dict of executor factory functions (lambdas)
            execution_sequence: Ordered list of executor IDs
            max_iterations: Maximum pipeline iterations
            
        Returns:
            Configured Pipeline (Workflow)
        """
        if not execution_sequence:
            raise ValueError("Execution sequence cannot be empty")
        
        # Set the first executor as start (by name)
        first_executor_id = execution_sequence[0]
        if first_executor_id not in executor_factories:
            raise ValueError(f"Executor '{first_executor_id}' not found")
        
        first_executor_instance = executor_factories[first_executor_id]()
        
        builder = WorkflowBuilder(max_iterations=max_iterations, name=pipeline_name, start_executor=first_executor_instance)
        
        # # Register all executor factories with the builder
        # for executor_id, factory in executor_factories.items():
        #     builder.register_executor(factory, name=executor_id)
        #     logger.debug(f"Registered executor factory: {executor_id}")
        
        # builder.set_start_executor(first_executor_id)
        
        # Create executor instances, reusing the first one already created
        executor_instances = {first_executor_id: first_executor_instance}
        for exec_id in execution_sequence[1:]:
            if exec_id not in executor_factories:
                logger.warning(f"Executor '{exec_id}' not found in factories, skipping")
                continue
            executor_instances[exec_id] = executor_factories[exec_id]()
        
        # Add sequential edges between consecutive executors
        for i in range(len(execution_sequence) - 1):
            current_id = execution_sequence[i]
            next_id = execution_sequence[i + 1]
            
            if current_id not in executor_instances or next_id not in executor_instances:
                logger.warning(
                    f"Skipping edge {current_id} -> {next_id}, one of executors not found"
                )
                continue
            
            if current_id == next_id:
                logger.warning(
                    f"Skipping edge from '{current_id}' to itself in execution sequence"
                )
                continue
            
            builder.add_edge(executor_instances[current_id], executor_instances[next_id])
            
            logger.debug(f"Added edge: {current_id} -> {next_id}")
        
        # Build and return pipeline
        pipeline = builder.build()
        return pipeline
    
    def _build_pipeline_from_edges(
        self,
        pipeline_name: str,
        executor_factories: Dict[str, Any],
        edges: List[Dict[str, Any]],
        execution_sequence: Optional[List[str]] = None,
        max_iterations: int = 100
    ) -> Workflow:
        """
        Build a workflow graph from edge configuration using executor factories.
        
        Supports advanced patterns:
        - Sequential edges: from: step1, to: step2
        - Parallel fan-out: from: step1, to: [step2, step3, step4]
        - Join fan-in: from: [step1, step2], to: step3
        - Conditional edges: from: step1, to: [{target: step2, condition: "..."}, ...]
          (type: conditional routes each item to the first matching target,
          type: conditional_parallel to every matching target)
        
        Args:
            executor_factories: Dict of executor factory functions (lambdas)
            edges: List of edge definitions
            execution_sequence: Optional fallback sequence for start executor
            max_iterations: Maximum pipeline iterations
            
        Returns:
            Configured Pipeline (Workflow)
        """
                
        # Determine start executor (returns string ID)
        start_executor_id = self._determine_start_executor(executor_factories, edges, execution_sequence)
        logger.debug(f"Start executor: {start_executor_id}")
        
        start_executor_instance = executor_factories[start_executor_id]()
        
        executor_instances = {start_executor_id: start_executor_instance}
        
        builder = WorkflowBuilder(max_iterations=max_iterations, name=pipeline_name, start_executor=start_executor_instance)
        
        # # Register all executor factories with the builder
        # for executor_id, factory in executor_factories.items():
        #     builder.register_executor(factory, name=executor_id)
        #     logger.debug(f"Registered executor factory: {executor_id}")
        
        # Process each edge
        for edge_def in edges:
            edge_type = edge_def.get('type', 'sequential')
            
            if self._is_conditional_edge(edge_def):
                self._add_conditional_edges(builder, executor_factories, executor_instances, edge_def)
            elif edge_type == 'sequential':
                self._add_sequential_edge(builder, executor_factories, executor_instances, edge_def)
            elif edge_type == 'parallel':
                self._add_parallel_edges(builder, executor_factories, executor_instances, edge_def)
            elif edge_type == 'join':
                self._check_join_edge(edge_def)
                self._add_join_edges(builder, executor_factories, executor_instances, edge_def)
            else:
                logger.warning(f"Unknown edge type '{edge_type}', treating as sequential")
                self._add_sequential_edge(builder, executor_factories, executor_instances, edge_def)
        
        # # Determine start executor (returns string ID)
        # start_executor_id = self._determine_start_executor(executor_factories, edges, execution_sequence)
        # builder.set_start_executor(start_executor_id)
        
        # logger.debug(f"Start executor: {start_executor_id}")
        
        # Build and return pipeline
        pipeline = builder.build()
        
        logger.info(f"Pipeline {pipeline.name} built successfully.")
        logger.debug(f'-' * 80)
        logger.debug(f"Built pipeline with following details:")
        logger.debug(f"\tName: {pipeline.name}\n\tExecutors: {pipeline.get_executors_list()}")
        logger.debug(f'\tEdges: {pipeline.edge_groups}')
        logger.debug(f'\tMax Iterations: {pipeline.max_iterations}')
        logger.debug(f'{pipeline.to_json()}')
        logger.debug(f'-' * 80)
        
        return pipeline
    
    def _determine_start_executor(
        self,
        executor_factories: Dict[str, Any],
        edges: List[Dict[str, Any]],
        execution_sequence: Optional[List[str]] = None
    ) -> str:
        """
        Determine the start executor ID from edges or execution sequence.
        
        Args:
            executor_factories: Dict of executor factory functions
            edges: List of edge definitions
            execution_sequence: Optional execution sequence
            
        Returns:
            Start executor ID (string)
        """
        # Try to find executor that is only a source (never a target)
        sources = set()
        targets = set()
        
        for edge_def in edges:
            from_exec = edge_def.get('from')
            to_exec = edge_def.get('to')
            
            # Handle from being a list or single value
            if isinstance(from_exec, list):
                sources.update(from_exec)
            elif from_exec:
                sources.add(from_exec)
            
            # Handle to being a list, dict list (conditional), or single value
            for to_item in (to_exec if isinstance(to_exec, list) else [to_exec]):
                if isinstance(to_item, dict):
                    # Conditional edge target
                    if isinstance(to_item.get('target'), str):
                        targets.add(to_item['target'])
                elif to_item:
                    targets.add(to_item)
        
        # Start executor should be in sources but not in targets
        start_candidates = sources - targets
        
        if start_candidates:
            start_id = next(iter(start_candidates))
            logger.debug(f"Determined start executor from edges: {start_id}")
            return start_id
        elif execution_sequence:
            start_id = execution_sequence[0]
            logger.debug(f"Using first executor from execution_sequence: {start_id}")
            return start_id
        else:
            # Fallback to first executor in dict
            start_id = next(iter(executor_factories.keys()))
            logger.warning(f"Could not determine start executor, using first: {start_id}")
            return start_id
    
    def _add_sequential_edge(
        self,
        builder: WorkflowBuilder,
        executor_factories: Dict[str, Any],
        executor_instances: Dict[str, Any],
        edge_def: Dict[str, Any]
    ) -> None:
        """Add a sequential edge: from -> to."""
        from_id = edge_def.get('from')
        to_id = edge_def.get('to')
        
        if not from_id or not to_id:
            logger.warning(f"Sequential edge missing from or to: {edge_def}")
            return
        
        if from_id not in executor_factories or to_id not in executor_factories:
            logger.warning(f"Sequential edge references executor not found in factories, might be a disabled executor: {from_id} -> {to_id}")
            return
        
        from_executor_instance = executor_instances.get(from_id) or executor_factories.get(from_id)()
        to_executor_instance = executor_instances.get(to_id) or executor_factories.get(to_id)()
        
        if executor_instances.get(from_id) is None:
            executor_instances[from_id] = from_executor_instance
        if executor_instances.get(to_id) is None:
            executor_instances[to_id] = to_executor_instance
        
        builder.add_edge(source=from_executor_instance, target=to_executor_instance)
        logger.debug(f"Added sequential edge: {from_id} -> {to_id}")
    
    def _add_parallel_edges(
        self,
        builder: WorkflowBuilder,
        executor_factories: Dict[str, Any],
        executor_instances: Dict[str, Any],
        edge_def: Dict[str, Any]
    ) -> None:
        """Add parallel edges: from -> [to1, to2, to3] (fan-out)."""
        from_id = edge_def.get('from')
        to_ids = edge_def.get('to', [])
        
        if not from_id:
            logger.warning(f"Parallel edge missing from: {edge_def}")
            return
        
        if not isinstance(to_ids, list):
            to_ids = [to_ids]
        
        if from_id not in executor_factories:
            logger.warning(f"Parallel edge references unknown source executor, might be a disabled executor: {from_id}")
            return
        
        to_ids_found = []
        # Add edge to each target (parallel fan-out)
        for to_id in to_ids:
            if to_id not in executor_factories:
                logger.warning(f"Parallel edge references unknown target executor, might be a disabled executor: {to_id}")
                continue
            to_ids_found.append(to_id)
        
        from_executor_instance = executor_instances.get(from_id) or executor_factories.get(from_id)()
        to_executor_instances = [executor_instances.get(tid) or executor_factories.get(tid)() for tid in to_ids_found]
        
        if executor_instances.get(from_id) is None:
            executor_instances[from_id] = from_executor_instance
        for tid, instance in zip(to_ids_found, to_executor_instances):
            if executor_instances.get(tid) is None:
                executor_instances[tid] = instance
        
        builder.add_fan_out_edges(source=from_executor_instance, targets=to_executor_instances)
        logger.debug(f"Added fan-out edges: {from_id} -> {to_ids_found}")
    
    def _add_join_edges(
        self,
        builder: WorkflowBuilder,
        executor_factories: Dict[str, Any],
        executor_instances: Dict[str, Any],
        edge_def: Dict[str, Any]
    ) -> None:
        """Add join edges: [from1, from2, from3] -> to (fan-in)."""
        from_ids = edge_def.get('from', [])
        to_id = edge_def.get('to')
        
        if not isinstance(from_ids, list):
            from_ids = [from_ids]
        
        if not to_id:
            logger.warning(f"Join edge missing to: {edge_def}")
            return
        
        if to_id not in executor_factories:
            logger.warning(f"Join edge references unknown target executor, might be a disabled executor: {to_id}")
            return
        
        # Add edge from each source to target (fan-in)
        from_ids_found = []
        for from_id in from_ids:
            if from_id not in executor_factories:
                logger.warning(f"Join edge references unknown source executor, might be a disabled executor: {from_id}")
                continue
            from_ids_found.append(from_id)
        
        from_executor_instances = [executor_instances.get(fid) or executor_factories.get(fid)() for fid in from_ids_found]
        to_executor_instance = executor_instances.get(to_id) or executor_factories.get(to_id)()
        
        if executor_instances.get(to_id) is None:
            executor_instances[to_id] = to_executor_instance
        for fid, instance in zip(from_ids_found, from_executor_instances):
            if executor_instances.get(fid) is None:
                executor_instances[fid] = instance
        
        builder.add_fan_in_edges(sources=from_executor_instances, target=to_executor_instance)
        logger.debug(f"Added join edge: {from_ids_found} -> {to_id}")
        
        # Note: Agent Framework handles fan-in naturally when multiple edges point to same target
        # The wait_strategy is informational for now, could be used with custom executors
    
    @staticmethod
    def _target_entries(to: Any) -> List[Any]:
        """The entries of an edge's ``to``, whether it is a list or a single value."""
        return to if isinstance(to, list) else [to]
    
    def _is_conditional_edge(self, edge_def: Dict[str, Any]) -> bool:
        """
        Whether an edge routes items by condition.
        
        That is the case for the ``conditional`` and ``conditional_parallel`` types, and for
        ``sequential`` (or no type) and ``parallel`` edges whose ``to`` holds target objects.
        """
        edge_type = edge_def.get('type', 'sequential')
        if edge_type in CONDITIONAL_EDGE_TYPES:
            return True
        if edge_type in ('sequential', 'parallel'):
            return any(isinstance(t, dict) for t in self._target_entries(edge_def.get('to')))
        return False
    
    def _check_join_edge(self, edge_def: Dict[str, Any]) -> None:
        """Reject conditions on a join edge (a join waits for every incoming branch)."""
        if any(isinstance(t, dict) for t in self._target_entries(edge_def.get('to'))):
            raise ValueError(
                f"Join edge from {edge_def.get('from')}: conditions are not supported on join edges; "
                "put the condition on the edge that leads into the branch"
            )
    
    @classmethod
    def _invalid_regex_in(cls, group: ConditionGroup) -> Optional[str]:
        """
        The first problem with a ``regex_match`` pattern in a parsed condition (nested groups
        included), or None. Parsing only stores the pattern; without this check an invalid one
        would fail every item at run time.
        """
        for condition in group.conditions:
            if isinstance(condition, ConditionGroup):
                problem = cls._invalid_regex_in(condition)
                if problem:
                    return problem
            elif condition.operator == ComparisonOperator.REGEX_MATCH:
                if not isinstance(condition.value, str):
                    return f"'{condition.field_path} regex_match' needs a quoted regular expression"
                try:
                    re.compile(condition.value)
                except re.error as e:
                    return f"invalid regular expression '{condition.value}': {e}"
        return None
    
    def _parse_conditional_targets(
        self,
        from_id: str,
        to: Any,
        first_match: bool
    ) -> List[RouteTarget]:
        """
        Validate and parse the targets of a conditional edge.
        
        Raises:
            ValueError: naming the edge (its source) and the target, never item data
        """
        edge_label = f"Conditional edge from '{from_id}'"
        entries = to if isinstance(to, list) else ([] if to is None else [to])
        if not entries:
            raise ValueError(f"{edge_label}: 'to' must list at least one target")
        
        evaluator = SecureConditionEvaluator()
        route_targets: List[RouteTarget] = []
        
        for position, entry in enumerate(entries, start=1):
            if isinstance(entry, str):
                entry = {'target': entry}
            if not isinstance(entry, dict):
                raise ValueError(f"{edge_label}, target #{position}: expected an executor id or an object with 'target'")
            
            target_id = entry.get('target')
            if not isinstance(target_id, str) or not target_id.strip():
                raise ValueError(f"{edge_label}, target #{position}: it has no 'target' executor id")
            target_label = f"{edge_label} to '{target_id}'"
            
            unknown_keys = sorted(str(k) for k in entry if k not in CONDITIONAL_TARGET_KEYS)
            if unknown_keys:
                raise ValueError(
                    f"{target_label}: unknown key(s) {unknown_keys}; "
                    f"a target accepts only {list(CONDITIONAL_TARGET_KEYS)}"
                )
            
            condition = entry.get('condition')
            if condition is not None and not isinstance(condition, str):
                raise ValueError(f"{target_label}: 'condition' must be a string")
            condition = condition.strip() if condition is not None else None
            
            is_default = condition is not None and condition.lower() == 'default'
            parsed_condition = None
            if condition is None:
                if first_match:
                    raise ValueError(
                        f"{target_label}: a 'conditional' edge needs a 'condition' (or 'default') on every target"
                    )
            elif not is_default:
                parse_error = None
                try:
                    parsed_condition = evaluator.parse_condition_string(condition)
                except Exception as e:
                    parse_error = str(e)
                if parse_error is None:
                    parse_error = self._invalid_regex_in(parsed_condition)
                if parse_error is not None:
                    raise ValueError(f"{target_label}: invalid condition '{condition}': {parse_error}")
            
            route_targets.append(RouteTarget(target_id=target_id, condition=parsed_condition, is_default=is_default))
        
        defaults = [t.target_id for t in route_targets if t.is_default]
        if len(defaults) > 1:
            raise ValueError(f"{edge_label}: more than one default target {defaults}; an edge has at most one")
        
        seen = set()
        for target in route_targets:
            if target.target_id in seen:
                raise ValueError(f"{edge_label}: target '{target.target_id}' is listed more than once")
            seen.add(target.target_id)
        
        return route_targets
    
    def _add_conditional_edges(
        self,
        builder: WorkflowBuilder,
        executor_factories: Dict[str, Any],
        executor_instances: Dict[str, Any],
        edge_def: Dict[str, Any]
    ) -> None:
        """
        Add a conditional edge: from -> [{target, condition}, ...].
        
        An internal router executor sits between the source and the targets. It sends each
        target the items that meet its condition, or an empty not-routed batch so that a
        join after the branches still fires.
        """
        from_id = edge_def.get('from')
        if not isinstance(from_id, str) or not from_id:
            raise ValueError(
                f"Conditional edge: 'from' must be a single executor id, got {from_id!r}"
            )
        
        edge_type = edge_def.get('type', 'sequential')
        first_match = edge_type not in ('conditional_parallel', 'parallel')
        route_targets = self._parse_conditional_targets(from_id, edge_def.get('to'), first_match)
        
        if from_id not in executor_factories:
            logger.warning(f"Conditional edge references unknown source executor, might be a disabled executor: {from_id}")
            return
        
        available_targets = []
        for target in route_targets:
            if target.target_id not in executor_factories:
                logger.warning(
                    f"Conditional edge from '{from_id}' references unknown target executor, "
                    f"might be a disabled executor: {target.target_id}"
                )
                continue
            available_targets.append(target)
        
        if not available_targets:
            logger.warning(f"Conditional edge from '{from_id}' has no target in the pipeline, skipping")
            return
        
        router_id = router_id_for(from_id)
        if router_id in executor_instances:
            raise ValueError(
                f"Conditional edge from '{from_id}': there is more than one conditional edge from this "
                "executor; list all its targets in a single edge"
            )
        
        def get_instance(executor_id: str) -> Any:
            if executor_instances.get(executor_id) is None:
                executor_instances[executor_id] = executor_factories[executor_id]()
            return executor_instances[executor_id]
        
        from_executor_instance = get_instance(from_id)
        target_instances = [get_instance(t.target_id) for t in available_targets]
        router = ConditionalRouter(from_id, available_targets, first_match=first_match)
        executor_instances[router_id] = router
        
        builder.add_edge(source=from_executor_instance, target=router)
        # One single edge per target, not a fan-out group: the router sends targeted messages and the
        # engine delivers the targeted messages of one fan-out group one after the other, so the
        # branches would run in series. Each single edge only takes the messages addressed to its
        # target and drops the others.
        for target_instance in target_instances:
            builder.add_edge(source=router, target=target_instance)
        
        logger.debug(
            f"Added conditional edge ({'first match' if first_match else 'every match'}): "
            f"{from_id} -> {[t.target_id for t in available_targets]}"
        )
    
    
    def get_pipeline_names(self) -> List[str]:
        """Get list of available workflow names."""
        return list(self._pipeline_configs.keys())
    
    
    def validate_pipeline_executors(
        self,
        pipeline_name: str
    ) -> Dict[str, Any]:
        """
        Validate executors in a workflow configuration.
        
        Args:
            pipeline_name: Name of workflow to validate
            
        Returns:
            Validation results dict with errors and warnings
        """
        if pipeline_name not in self._pipeline_configs:
            return {
                "valid": False,
                "errors": [f"Pipeline '{pipeline_name}' not found"],
                "warnings": []
            }
        
        pipeline_config = self._pipeline_configs[pipeline_name]
        errors = []
        warnings = []
        
        # Validate each executor
        for exec_def in pipeline_config.get('executors', []):
            executor_id = exec_def['id']
            executor_type = exec_def['type']
            
            # Check if executor type exists
            if executor_type not in self.executor_registry:
                errors.append(
                    f"Executor '{executor_id}': type '{executor_type}' not found in catalog"
                )
                continue
            
            # Get executor config
            executor_config = self.executor_registry.get_executor_config(executor_type)
            
            # Validate settings
            try:
                executor_config.validate_settings(exec_def.get('settings', {}))
            except Exception as e:
                errors.append(
                    f"Executor '{executor_id}': invalid settings - {e}"
                )
            
        
        return {
            "valid": len(errors) == 0,
            "errors": errors,
            "warnings": warnings
        }
