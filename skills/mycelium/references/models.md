# Shared local models

Many agents share one loaded model. It loads when asked for, so the first answer can take a while.

- **As an agent:** `python -m mycelium.agent`. `--help` shows how to pick a model or context size.
- **From code:** the gateway speaks the OpenAI API at its address plus `/v1`. `GET /v1/models` lists the models. Send independent prompts as separate requests at the same time.

Keep the files in `~/.config/myce/` out of projects and jobs. [Access, images, long conversations and errors](https://github.com/1kuna/mycelium/blob/main/docs/services.md)
