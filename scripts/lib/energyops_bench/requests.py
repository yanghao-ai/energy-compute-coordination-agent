import asyncio
from contextlib import asynccontextmanager
import datetime as dt
import json
import ssl
import time


async def response_body(reader, headers):
    if "chunked" in headers.get("transfer-encoding", "").lower():
        while True:
            line = await reader.readline()
            if not line:
                raise RuntimeError("truncated HTTP chunk header")
            length = int(line.split(b";", 1)[0].strip(), 16)
            if not length:
                return
            yield await reader.readexactly(length)
            if await reader.readexactly(2) != b"\r\n":
                raise RuntimeError("invalid HTTP chunk terminator")
    else:
        remaining = int(headers["content-length"]) if "content-length" in headers else None
        while remaining is None or remaining:
            data = await reader.read(65536 if remaining is None else min(65536, remaining))
            if not data:
                if remaining:
                    raise RuntimeError("truncated HTTP body")
                return
            if remaining is not None:
                remaining -= len(data)
            yield data


@asynccontextmanager
async def request_timeout(seconds):
    task = asyncio.current_task()
    expired = False

    def cancel():
        nonlocal expired
        expired = True
        task.cancel()

    timer = asyncio.get_running_loop().call_later(seconds, cancel)
    try:
        yield
    except asyncio.CancelledError:
        if expired:
            raise TimeoutError("request timeout") from None
        raise
    finally:
        timer.cancel()


async def completion(host, port, item, scheduled, timeout, model, *,
                     api="completions", base_path="", tls=False, token="", priority=None):
    if priority is not None and type(priority) is not int:
        raise ValueError("priority must be an explicitly supplied integer")
    started = time.monotonic()
    record = {"requestID": item["requestID"], "attempt": 0, "atSeconds": item["atSeconds"],
              "success": False, "qualityPass": False, "ttftMs": None, "tpotMs": None,
              "e2eMs": None, "inputTokens": None, "outputTokens": None,
              "sendLagMs": max(0, (started - scheduled) * 1000), "error": "",
              "semanticCorrectnessAssessed": False, "httpStatus": None,
              "doneReceived": False}
    writer = None
    try:
        async with request_timeout(timeout):
            reader, writer = await asyncio.open_connection(
                host, port, limit=1024 * 1024,
                ssl=ssl.create_default_context() if tls else None)
            body = {"model": model, "max_tokens": item["maxTokens"],
                    "temperature": item["temperature"], "seed": item["seed"],
                    "stream": True, "stream_options": {"include_usage": True}}
            body.update({"messages": item["messages"]} if api == "chat" else {"prompt": item["prompt"]})
            if priority is not None:
                body["priority"] = priority
            if item.get("ignoreEos"):
                body["ignore_eos"] = True
            payload = json.dumps(body).encode()
            if "\r" in token or "\n" in token:
                raise ValueError("invalid authorization token")
            authorization = f"Authorization: Bearer {token}\r\n" if token else ""
            path = base_path.rstrip("/") + ("/v1/chat/completions" if api == "chat" else "/v1/completions")
            writer.write((f"POST {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
                          f"Content-Type: application/json\r\nContent-Length: {len(payload)}\r\n"
                          f"{authorization}Connection: close\r\n\r\n").encode() + payload)
            await writer.drain()
            status = (await reader.readline()).decode().split()
            record["httpStatus"] = int(status[1])
            if record["httpStatus"] != 200:
                raise RuntimeError("HTTP " + status[1])
            headers = {}
            while True:
                line = await reader.readline()
                if line == b"\r\n":
                    break
                if not line:
                    raise RuntimeError("truncated HTTP headers")
                key, value = line.decode().split(":", 1)
                headers[key.lower()] = value.strip()
            pending, text_parts, usage = b"", [], None
            async for data in response_body(reader, headers):
                pending += data
                while b"\n" in pending:
                    line, pending = pending.split(b"\n", 1)
                    line = line.strip()
                    if not line.startswith(b"data:"):
                        continue
                    content = line[5:].strip()
                    if content == b"[DONE]":
                        record["doneReceived"] = True
                        break
                    chunk = json.loads(content)
                    if chunk.get("error"):
                        raise RuntimeError("inference stream error")
                    usage = chunk.get("usage") or usage
                    for choice in (chunk.get("choices") or [])[:1]:
                        text = choice.get("delta", {}).get("content", "") if api == "chat" else choice.get("text", "")
                        if not isinstance(text, str):
                            raise RuntimeError("invalid stream text")
                        if text and record["ttftMs"] is None:
                            record["ttftMs"] = (time.monotonic() - started) * 1000
                        text_parts.append(text)
                if record["doneReceived"]:
                    break
            text = "".join(text_parts)
            if not record["doneReceived"] or record["ttftMs"] is None or not text.strip():
                raise RuntimeError("incomplete or empty completion stream")
            if not isinstance(usage, dict):
                raise RuntimeError("missing streaming usage")
            for key in ("prompt_tokens", "completion_tokens"):
                if type(usage.get(key)) is not int or usage[key] < 0:
                    raise RuntimeError("invalid streaming usage")
            if usage["prompt_tokens"] != item["inputTokens"] or usage["completion_tokens"] < 1:
                raise RuntimeError("frozen tokenizer or output token count mismatch")
            if usage["completion_tokens"] > item["maxTokens"]:
                raise RuntimeError("server output exceeded configured token limit")
            record.update(success=True,
                          qualityPass=(item.get("expectedContains", "").casefold() in text.casefold()
                                       and usage["completion_tokens"] >= item.get("minOutputTokens", 1)),
                          inputTokens=usage["prompt_tokens"], outputTokens=usage["completion_tokens"],
                          e2eMs=(time.monotonic() - started) * 1000)
            if record["outputTokens"] > 1:
                record["tpotMs"] = (record["e2eMs"] - record["ttftMs"]) / (record["outputTokens"] - 1)
    except asyncio.CancelledError:
        record["error"] = "bounded drain deadline or safety cancellation"
    except (OSError, ValueError, RuntimeError, TimeoutError, asyncio.TimeoutError, KeyError, IndexError,
            TypeError, AttributeError, asyncio.IncompleteReadError) as exc:
        record["error"] = str(exc) or type(exc).__name__
    finally:
        if writer is not None:
            writer.close()
        record["finishedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
    return record
