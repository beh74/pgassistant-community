# LLM parameter recommendations

LLM parameters depend on both the model and the API provider. Treat these examples as starting points, then adjust them to the model build, provider limits, and available memory. In pgAssistant, save Ollama settings under **Ollama native API parameters** and hosted OpenAI-compatible settings under **OpenAI-compatible API parameters**.

## Ollama — Qwen3:8b

Qwen3 supports thinking and non-thinking modes. The values below follow Qwen's published sampling recommendations. The 32,768-token context matches the native context length of the standard Qwen3 model and pgAssistant's current Qwen3 default. `num_predict: -1` leaves output uncapped, as in pgAssistant's current Ollama defaults.

### Thinking enabled

```json
{
  "think": true,
  "temperature": 0.6,
  "options": {
    "num_predict": -1,
    "num_ctx": 32768,
    "top_p": 0.95,
    "top_k": 20,
    "min_p": 0.0,
    "presence_penalty": 1.5
  }
}
```

### Thinking disabled

```json
{
  "think": false,
  "temperature": 0.7,
  "options": {
    "num_predict": -1,
    "num_ctx": 32768,
    "top_p": 0.8,
    "top_k": 20,
    "min_p": 0.0,
    "presence_penalty": 1.5
  }
}
```

Use the first configuration when analysis quality matters most. The second asks Ollama to return a direct answer without a separate thinking stream. If quantized output repeats itself, Qwen recommends a presence penalty between 0 and 2; `1.5` is its suggested starting point for quantized models. A stronger penalty can affect language consistency, so lower it if the answers become unnatural.

## Ollama — Qwen4:35b-a3b

The Qwen4 Ollama model advertises a native context window of up to 1,048,576 tokens. That is a model capability, not a practical default: context allocation depends on the Ollama build and available memory. Start with 32,768 or 65,536 tokens, then raise it only if the host can keep the model and KV cache in memory. This avoids the 8,192-token context that was too small for the prompt in the reported test.

For a direct response, matching the successful `ollama run ... --think=false` test:

```json
{
  "think": false,
  "options": {
    "num_predict": -1,
    "num_ctx": 65536
  }
}
```

To retain reasoning, omit `think` to use the model default, or select a supported effort level such as `"high"`. Qwen4/Ollama also documents `low`, `high`, `xhigh`, and `off`; support can depend on the installed Ollama version. If memory is constrained, reduce `num_ctx` to `32768` before changing the model's other settings.

## Infomaniak — Qwen3.8-27B-FP8 via `/openai/v1`

This is the configuration reported as working with Infomaniak's OpenAI-compatible endpoint. It uses medium reasoning effort, Qwen's thinking-mode sampling values, and an 65,536-token completion budget:

```json
{
  "reasoning_effort": "medium",
  "temperature": 1.0,
  "top_p": 0.95,
  "max_completion_tokens": 65536,
  "presence_penalty": 0.0
}
```

Qwen3.8 documents `reasoning_effort` values `low`, `medium`, and `xhigh`; `medium` is a reasonable balance for table and SQL analysis. Keep the known-working JSON above as the baseline. Sampling fields such as `top_k`, `min_p`, and `repetition_penalty` also appear in Qwen's model guidance, but add them only if the Infomaniak endpoint accepts them; supported fields vary by inference provider and an unsupported field can produce HTTP 400.

## References

- [Ollama Qwen3 model page](https://ollama.com/library/qwen3:8b) — model details and sampling recommendations.
- [Ollama Qwen4 model page](https://ollama.com/library/qwen4:35b-a3b) — context window and thinking levels.
- [Qwen3.8-27B-FP8 model card](https://huggingface.co/Qwen/Qwen3.8-27B-FP8) — sampling settings and `reasoning_effort` for the OpenAI-compatible API.
- [Infomaniak AI model catalog](https://www.infomaniak.com/en/hosting/ai-services/open-source-models) — model availability and published input limits.
