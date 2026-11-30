# One entry on every accelerator

A PyTorch job trains a CNN on scikit-learn's bundled digits and writes
`metrics.json`. It runs unchanged on CUDA, Intel Arc (XPU), Apple Metal and CPU,
taking the device from `MYCE_DEVICE`. The supplied lock covers Linux amd64,
Linux arm64 and macOS arm64. The entry uses the local file checkpoint policy
and resumes at the next unprocessed batch.

From a Mycelium checkout, copy the example and bundle the Python client source
with the job. The worker builds the locked training environment independently:

```sh
project=$(mktemp -d)
cp docs/examples/run-anywhere/{train.py,pyproject.toml,uv.lock} "$project/"
git archive HEAD clients/python/src | tar -x -C "$project"
cd "$project"
myce init --resumable --entry train --python 3.12 --output metrics.json -- \
  env PYTHONPATH=clients/python/src python train.py
printf 'accepted/\n.mycelium/receipts/\n' > .gitignore
git init
git add .
git commit -m 'Add resumable digits training'
myce dev -- myce run --entry train --out accepted
```

For accelerator placement, copy the supplied `.mycelium/adapter.yaml` into
the new project in place of generating the CPU entry with `myce init`. Run
with `myce run --entry train --out accepted` on installed Mycelium. The earlier
accelerator runs are described in the [research note](https://github.com/1kuna/mycelium/blob/fd74bf1b5e0c74feaabef92541a4f80e2164496d/docs/research/run-anywhere-entry-2026-11.md).

## Checkpoint recipes

All recipes use one `Checkpoint()` on the main process of an individual job,
with `advanced: {resumable: true, checkpoint: local_files}`. Create the helper
at startup, restore before doing work, and put `StopSignal()` around the run.
Check `stop.requested or checkpoint.due()` at work boundaries. Save and exit
if asked to stop. Use the full expected generation size for
`expected_bytes`. Let the save finish and close all its files before exiting.
The examples below cover single-process training.

### PyTorch

[train.py](train.py) saves model and AdamW state along with the next batch
position and loss accumulator. On startup it uses
`checkpoint.load(format="torch", map_location="cpu")`. Loading state into
the initialized model and optimizer places tensors on the selected device
and keeps AdamW step counters on CPU. Save other state you need to resume,
such as a scheduler, sampler position or random generator state. The
helper's tensor format permits cross-target placement on compatible workers.

### Lightning

Use `trainer.fit(model, ckpt_path=str(restored / "trainer.ckpt") if restored else None)`
with `restored = checkpoint.load_files()`. Disable automatic checkpointing if
Mycelium owns the timing. In a callback at a safe training batch boundary:

```python
class SaveToMycelium(Callback):
    def on_train_batch_end(self, trainer, pl_module, outputs, batch, batch_idx):
        stopping = stop.requested
        if stopping or checkpoint.due():
            with checkpoint.save_files(expected_bytes=estimated_bytes) as folder:
                trainer.save_checkpoint(folder / "trainer.ckpt")
        if stopping:
            trainer.should_stop = True
```

Instantiate the callback inside the scope of `checkpoint`, `stop` and
`estimated_bytes`. Use this callback at a boundary the selected Lightning
loop can resume from and configure any minimum step or epoch count so
`trainer.should_stop` can exit there.

### Hugging Face Trainer

Use `trainer.train(resume_from_checkpoint=str(restored) if restored else None)`
with `restored = checkpoint.load_files()`. Use a Trainer output directory for
its temporary saves and keep `save_only_model=False` so optimizer and
scheduler state are included. Use a callback to request a save once the
optimizer step finishes, then publish the generated Trainer directory:

```python
class SaveToMycelium(TrainerCallback):
    def on_step_end(self, args, state, control, **kwargs):
        if stop.requested or checkpoint.due():
            control.should_save = True
        if stop.requested:
            control.should_training_stop = True
        return control

    def on_save(self, args, state, control, **kwargs):
        source = Path(args.output_dir) / f"checkpoint-{state.global_step}"
        with checkpoint.save_files(expected_bytes=estimated_bytes) as folder:
            shutil.copytree(source, folder, dirs_exist_ok=True)
        return control
```

Import `Path` from `pathlib` and `shutil`. Use `save_strategy="no"` when
Mycelium is responsible for requesting each save. If evaluation or model
selection uses Trainer's checkpoint strategy, keep its required saves and
publish them through the same callback.

### Accelerate

Register custom sampler or cursor state with
`accelerator.register_for_checkpointing(cursor)`. After preparing the model
and optimizer and before the training loop:

```python
restored = checkpoint.load_files()
if restored is not None:
    accelerator.load_state(str(restored))
```

After each complete optimizer step:

```python
stopping = stop.requested
if stopping or checkpoint.due():
    with checkpoint.save_files(expected_bytes=estimated_bytes) as folder:
        accelerator.save_state(str(folder))
if stopping:
    break
```

Use `resume_compatibility` only for tested combinations when the framework
writes its own checkpoint files. See the [generation contract](../../files.md#local-file-checkpoint-generations).
