"""Explicit inference-engine contracts; adding an engine requires an adapter."""


def resolve(config):
    engine = config.get("engine", {"type": config["model"]["runtime"], "version": "unspecified"})
    if (not isinstance(engine, dict) or set(engine) - {"type", "version"}
            or engine.get("type") != "vllm" or config["model"]["runtime"] != "vllm"
            or not isinstance(engine.get("version"), str) or not engine["version"].strip()):
        raise ValueError("supported engine: explicit vllm type/version with model.runtime=vllm")
    return dict(engine)


def queue_metrics(config):
    resolve(config)
    return {"running": "vllm:num_requests_running", "waiting": "vllm:num_requests_waiting"}


def contract(config):
    return dict(resolve(config), requestAPIs=["completions", "chat"],
                queueMetrics=queue_metrics(config), versionVerification="declared, not independently verified")
