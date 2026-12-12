import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "react-router";
import {
  Button,
  Field,
  Fieldset,
  Modal,
  Notice,
  Radio,
  SelectionControlAndLabel,
} from "@earendil-works/elanor-react";
import { api, errorMessage, type Task } from "@/lib/api";

type RetryMode = "inplace" | "spawn";

function useInvalidateTask(task: Task) {
  const client = useQueryClient();
  return () =>
    Promise.all([
      client.invalidateQueries({ queryKey: ["task", task.taskId] }),
      client.invalidateQueries({ queryKey: ["tasks"] }),
      client.invalidateQueries({ queryKey: ["run"] }),
      client.invalidateQueries({ queryKey: ["queues"] }),
      client.invalidateQueries({ queryKey: ["queue", task.queueName] }),
    ]);
}

export function RetryDialog({
  task,
  open,
  onOpenChange,
  onDone,
}: {
  task: Task;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onDone: (message: string) => void;
}) {
  const navigate = useNavigate();
  const invalidate = useInvalidateTask(task);
  const [mode, setMode] = useState<RetryMode>("inplace");
  const [attempts, setAttempts] = useState("");
  const [invalid, setInvalid] = useState<string | null>(null);

  const retry = useMutation({
    mutationFn: (count: number | undefined) =>
      api.retry({
        taskId: task.taskId,
        queueName: task.queueName,
        spawnNewTask: mode === "spawn",
        ...(count === undefined
          ? {}
          : mode === "spawn"
            ? { maxAttempts: count }
            : { extraAttempts: count }),
      }),
    onSuccess: async (result) => {
      await invalidate();
      onOpenChange(false);
      if (result.created) {
        navigate(
          `/tasks/${result.taskId}?queue=${encodeURIComponent(result.queueName)}`,
        );
        onDone(`Spawned a new task from ${task.taskName}.`);
      } else {
        onDone(`Retrying as attempt ${result.attempt}.`);
      }
    },
  });

  const fieldLabel = mode === "spawn" ? "Max attempts" : "Extra attempts";
  const placeholder =
    mode === "spawn" ? String(task.maxAttempts ?? task.attempts) : "1";
  const help =
    mode === "spawn"
      ? "Total attempts for the new task. Empty keeps the original setting."
      : `Added to the ${task.attempts} attempts made so far. Empty adds one.`;

  const submit = () => {
    const raw = attempts.trim();
    if (raw !== "" && !/^[1-9]\d*$/.test(raw)) {
      setInvalid(`${fieldLabel} must be a whole number of at least 1.`);
      return;
    }
    setInvalid(null);
    retry.mutate(raw === "" ? undefined : Number(raw));
  };

  return (
    <Modal.Root
      open={open}
      onOpenChange={(next) => {
        onOpenChange(next);
        if (!next) {
          retry.reset();
          setInvalid(null);
        }
      }}
    >
      <Modal.Portal>
        <Modal.Backdrop />
        <Modal.Viewport>
          <Modal.Popup>
            <Modal.Title>Retry {task.taskName}</Modal.Title>
            <Modal.Description>
              The task failed after {task.attempts}{" "}
              {task.attempts === 1 ? "attempt" : "attempts"}.
            </Modal.Description>
            <Modal.Body>
              <form
                id="retry-form"
                className="dialog-form"
                onSubmit={(event) => {
                  event.preventDefault();
                  submit();
                }}
              >
                <Fieldset.Root
                  render={
                    <Radio.Group
                      value={mode}
                      onValueChange={(value) => {
                        setMode(value as RetryMode);
                        setAttempts("");
                        setInvalid(null);
                      }}
                    />
                  }
                >
                  <Fieldset.Legend>How to retry</Fieldset.Legend>
                  <SelectionControlAndLabel
                    control={
                      <Radio.Root value="inplace">
                        <Radio.Indicator />
                      </Radio.Root>
                    }
                  >
                    Retry this task, keeping its checkpoints
                  </SelectionControlAndLabel>
                  <SelectionControlAndLabel
                    control={
                      <Radio.Root value="spawn">
                        <Radio.Indicator />
                      </Radio.Root>
                    }
                  >
                    Spawn a new task with the same parameters
                  </SelectionControlAndLabel>
                </Fieldset.Root>
                <Field.Root invalid={invalid !== null}>
                  <Field.Label>{fieldLabel}</Field.Label>
                  <Field.Control
                    className="native-input"
                    type="number"
                    min={1}
                    step={1}
                    inputMode="numeric"
                    placeholder={placeholder}
                    value={attempts}
                    onChange={(event) => setAttempts(event.currentTarget.value)}
                  />
                  <Field.Description>{help}</Field.Description>
                  {invalid ? <Field.Error match>{invalid}</Field.Error> : null}
                </Field.Root>
                {retry.isError ? (
                  <Notice.Root semantic="negative">
                    <Notice.Icon />
                    <Notice.Title>{errorMessage(retry.error)}</Notice.Title>
                  </Notice.Root>
                ) : null}
              </form>
            </Modal.Body>
            <Modal.Actions>
              <Modal.Close render={<Button hierarchy="secondary" />}>
                Cancel
              </Modal.Close>
              <Button type="submit" form="retry-form" pending={retry.isPending}>
                {retry.isPending
                  ? "Retrying…"
                  : mode === "spawn"
                    ? "Spawn task"
                    : "Retry"}
              </Button>
            </Modal.Actions>
          </Modal.Popup>
        </Modal.Viewport>
      </Modal.Portal>
    </Modal.Root>
  );
}

export function CancelDialog({
  task,
  open,
  onOpenChange,
  onDone,
}: {
  task: Task;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onDone: (message: string) => void;
}) {
  const invalidate = useInvalidateTask(task);
  const cancel = useMutation({
    mutationFn: () =>
      api.cancel({ taskId: task.taskId, queueName: task.queueName }),
    onSuccess: async () => {
      await invalidate();
      onOpenChange(false);
      onDone("Task cancelled.");
    },
  });

  return (
    <Modal.Root
      open={open}
      onOpenChange={(next) => {
        onOpenChange(next);
        if (!next) cancel.reset();
      }}
    >
      <Modal.Portal>
        <Modal.Backdrop />
        <Modal.Viewport>
          <Modal.Popup>
            <Modal.Title>Cancel {task.taskName}?</Modal.Title>
            <Modal.Description>
              The task stops at its next checkpoint and is not retried. A worker
              that is running it now finds out when it next talks to the
              database. This cannot be undone.
            </Modal.Description>
            {cancel.isError ? (
              <Modal.Body>
                <Notice.Root semantic="negative">
                  <Notice.Icon />
                  <Notice.Title>{errorMessage(cancel.error)}</Notice.Title>
                </Notice.Root>
              </Modal.Body>
            ) : null}
            <Modal.Actions>
              <Modal.Close render={<Button hierarchy="secondary" />}>
                Keep running
              </Modal.Close>
              <Button
                semantic="negative"
                pending={cancel.isPending}
                onClick={() => cancel.mutate()}
              >
                {cancel.isPending ? "Cancelling…" : "Cancel task"}
              </Button>
            </Modal.Actions>
          </Modal.Popup>
        </Modal.Viewport>
      </Modal.Portal>
    </Modal.Root>
  );
}
