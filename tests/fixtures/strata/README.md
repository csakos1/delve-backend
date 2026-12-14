# Strata samples (delve-infra D-72)

Strata 0.1.73 serving Qwen3.8-Flash-Next IQ3_XXS on 127.0.0.1, read by hand and trimmed
(the `engine` and `hardware` parts shortened, the chat template cut):

- `health.json`, `props.json`, `slots-idle.json`: after loading, one request done.
- `metrics-reading.json`, `metrics-generating.json`: while a 1 522-token prompt is read and
  answered. `/slots` said `is_processing: true, n_prompt_tokens: 1522` throughout - the
  slot counts the prompt only, and has no task id.
- `metrics-idle.json`: after that request and a second one with the same prompt (1 515
  tokens reused from the conversation cache). `requests` is newest first; `totals` are
  running sums since the engine started (`since`), `prompt_tokens` including the reused.
