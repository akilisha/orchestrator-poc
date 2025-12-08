package io.orchestrator.visitor;

import io.orchestrator.node.Node;
import io.orchestrator.node.NodeStatus;
import io.orchestrator.node.Task;
import io.orchestrator.node.TaskStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Visitor that logs workflow state for observability.
 */
public class LoggingVisitor implements WorkflowVisitor {

    private static final Logger log = LoggerFactory.getLogger(LoggingVisitor.class);

    @Override
    public void startTraversal() {
        log.info("Starting workflow traversal");
    }

    @Override
    public void visitNode(Node node) {
        NodeStatus status = node.getStatus();
        log.info("Node: type={}, status={}, statistics={}",
            node.getType(), status, node.getStatistics());
    }

    @Override
    public void visitTask(Task task) {
        TaskStatus status = task.getStatus();
        log.info("Task: id={}, type={}, status={}, workflow={}, assignedTo={}",
            task.getId(), task.getType(), status, task.getWorkflowId(), task.getAssignedTo());
    }

    @Override
    public void endTraversal() {
        log.info("Workflow traversal complete");
    }
}


