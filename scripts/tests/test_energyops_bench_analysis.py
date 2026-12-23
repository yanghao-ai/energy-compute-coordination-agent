import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import asyncio
import json
import time
import unittest

from energyops_bench import analysis, requests


class QueueEvidenceTests(unittest.TestCase):
    def evidence(self, values):
        samples = [{"atSeconds": i, "pods": {"pod": {"waiting": value}}}
                   for i, value in enumerate(values)]
        return analysis.queue_evidence(samples, "pod", 0, len(values))

    def test_idle_and_bounded_oscillation_are_not_accumulation(self):
        self.assertEqual(self.evidence([0] * 180)["status"], "NO_ACCUMULATION_OBSERVED")
        self.assertEqual(self.evidence([i % 5 for i in range(300)])["status"],
                         "NO_ACCUMULATION_OBSERVED")

    def test_persistent_growth_is_not_hidden_by_short_term_slo(self):
        result = self.evidence([i / 10 for i in range(180)])
        self.assertEqual(result["status"], "ACCUMULATING")
        self.assertGreater(result["bootstrap95"][0], 0)

    def test_missing_telemetry_is_not_a_pass(self):
        with self.assertRaisesRegex(RuntimeError, "insufficient"):
            self.evidence([0] * 3)

    def test_rolling_slo_does_not_hide_a_bad_minute(self):
        trace = [{"atSeconds": i / 10} for i in range(2400)]
        records = [{"requestID": str(i), "attempt": 0, "success": True,
                    "qualityPass": True, "atSeconds": row["atSeconds"],
                    "ttftMs": 3000 if 1000 <= i < 1010 else 100,
                    "sendLagMs": 0, "tpotMs": 10, "e2eMs": 200,
                    "inputTokens": 10, "outputTokens": 10}
                   for i, row in enumerate(trace)]
        windows = analysis.quality_windows(records, trace, 60, 180)
        self.assertTrue(windows[0]["pass"])
        self.assertFalse(all(w["pass"] for w in windows))


class AsyncCompletionTests(unittest.IsolatedAsyncioTestCase):
    async def evaluate(self, usage, done=True):
        async def handle(reader, writer):
            headers = await reader.readuntil(b"\r\n\r\n")
            length = int(next(line.split(b":", 1)[1] for line in headers.split(b"\r\n")
                              if line.lower().startswith(b"content-length:")))
            request = json.loads(await reader.readexactly(length))
            self.assertEqual(request["stream_options"], {"include_usage": True})
            events = [{"choices": [{"text": "hello"}]}, {"choices": [], "usage": usage}]
            body = b"".join(b"data: " + json.dumps(e).encode() + b"\n\n" for e in events)
            if done:
                body += b"data: [DONE]\n\n"
            writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            for part in (body[:17], body[17:]):
                writer.write(f"{len(part):x}\r\n".encode() + part + b"\r\n")
            writer.write(b"0\r\n\r\n")
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(handle, "127.0.0.1", 0)
        try:
            item = {"requestID": "one", "atSeconds": 0, "prompt": "hello",
                    "inputTokens": 3, "maxTokens": 256, "temperature": 0, "seed": 20261020}
            return await requests.completion(
                "127.0.0.1", server.sockets[0].getsockname()[1], item,
                time.monotonic(), 60, "model")
        finally:
            server.close()
            await server.wait_closed()

    async def test_chunked_sse_preserves_token_usage(self):
        result = await self.evaluate({"prompt_tokens": 3, "completion_tokens": 2})
        self.assertTrue(result["success"])
        self.assertEqual(result["outputTokens"], 2)
        self.assertIsNotNone(result["tpotMs"])

    async def test_missing_done_and_wrong_tokenizer_fail(self):
        self.assertFalse((await self.evaluate(
            {"prompt_tokens": 3, "completion_tokens": 2}, done=False))["success"])
        self.assertFalse((await self.evaluate(
            {"prompt_tokens": 4, "completion_tokens": 2}))["success"])


if __name__ == "__main__":
    unittest.main()
