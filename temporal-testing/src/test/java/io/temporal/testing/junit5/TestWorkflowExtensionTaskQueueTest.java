package io.temporal.testing.junit5;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.temporal.client.WorkflowOptions;
import io.temporal.testing.TestWorkflowExtension;
import io.temporal.worker.Worker;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class TestWorkflowExtensionTaskQueueTest {

  private static final String TASK_QUEUE = "custom-task-queue";

  @RegisterExtension
  public static final TestWorkflowExtension testWorkflow =
      TestWorkflowExtension.newBuilder()
          .registerWorkflowImplementationTypes(GreetingWorkflowImpl.class)
          .setWorkerTaskQueue(TASK_QUEUE)
          .build();

  @WorkflowInterface
  public interface GreetingWorkflow {
    @WorkflowMethod
    String greet(String name);
  }

  public static class GreetingWorkflowImpl implements GreetingWorkflow {
    @Override
    public String greet(String name) {
      return "Hello, " + name + "!";
    }
  }

  @Test
  public void customTaskQueueIsUsedForTheWorkerAndTheInjectedOptions(
      GreetingWorkflow workflow, Worker worker, WorkflowOptions workflowOptions) {
    assertEquals(TASK_QUEUE, workflowOptions.getTaskQueue());
    assertEquals(TASK_QUEUE, worker.getTaskQueue());
    assertEquals("Hello, World!", workflow.greet("World"));
  }
}
