from ray.data._internal.execution.bundle_queue import (
    EstimateBytes,
    EstimateSize,
    RebundleQueue,
)
from ray.data._internal.execution.operators.task_pool_map_operator import (
    TaskPoolMapOperator,
)
from ray.data._internal.logical.interfaces import LogicalOperator, PhysicalPlan, Rule
from ray.data._internal.logical.operators import Filter, MapBatches, Project, Write


def _is_arrow_expression_operator(op: LogicalOperator) -> bool:
    if not isinstance(op, (Filter, Project)):
        return False
    if op.per_block_limit is not None or op.ray_remote_args_fn is not None:
        return False
    if isinstance(op, Filter):
        expr = op.predicate_expr
        return expr is not None and expr._is_pyarrow_convertible()
    return bool(op.exprs) and all(
        expr._is_pyarrow_convertible() for expr in op.get_all_exprs()
    )


class BundleExpressionInputs(Rule):
    """Combine small inputs for Arrow expression tasks after map fusion."""

    def apply(self, plan: PhysicalPlan) -> PhysicalPlan:
        min_bytes = plan.context.get_config("expression_min_bytes_per_bundle")
        if min_bytes is None:
            return plan
        if type(min_bytes) is not int or min_bytes <= 0:
            raise ValueError(
                "expression_min_bytes_per_bundle must be a positive integer"
            )
        # A failed task can have multiple inputs once bundling is enabled.
        if plan.context.max_errored_blocks != 0:
            return plan

        # Block shaping can coalesce outputs within a task. Restrict the rule
        # to the terminal expression chain so downstream UDF batches keep
        # their existing boundaries.
        safe_suffix = set()
        for op in reversed(list(plan.dag.post_order_iter())):
            if any(parent not in safe_suffix for parent in op.output_dependencies):
                continue
            logical_ops = op._logical_operators
            if len(logical_ops) == 1 and isinstance(logical_ops[0], Write):
                safe_suffix.add(op)
                continue
            if not isinstance(op, TaskPoolMapOperator):
                continue
            if not logical_ops or not all(
                _is_arrow_expression_operator(item) for item in logical_ops
            ):
                continue
            safe_suffix.add(op)
            (upstream,) = op.input_dependencies
            if not any(
                isinstance(item, MapBatches) for item in upstream._logical_operators
            ):
                continue

            # Preserve any existing input policy set by a physical rule.
            bundler = op._block_ref_bundler
            if (
                isinstance(bundler._strategy, EstimateSize)
                and not bundler.min_rows_per_bundle
            ):
                op._block_ref_bundler = RebundleQueue(EstimateBytes(min_bytes))
        return plan
