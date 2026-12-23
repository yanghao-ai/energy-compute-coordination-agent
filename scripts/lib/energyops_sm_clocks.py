"""Explicit independent SM-clock calibration; original auto mode requires user confirmation."""

import datetime as dt
import json
import os
import time


def validate(config):
    if (config.get("mode") not in ("auto", "locked") or
            config.get("originalAutoConfirmed") is not True or
            config.get("restoreMode") != "auto" or
            config.get("sampleSeconds") != 5 or
            type(config.get("mhz")) is not int or
            (config["mode"] == "auto" and config["mhz"] != 0) or
            (config["mode"] == "locked" and config["mhz"] <= 0)):
        raise ValueError("SM calibration requires explicit original-auto consent and 5s sampling")
    return config


class Device:
    def __init__(self):
        import pynvml
        self.nv = pynvml
        self.nv.nvmlInit()

    def handle(self, uuid):
        handle = self.nv.nvmlDeviceGetHandleByUUID(uuid)
        actual = self.nv.nvmlDeviceGetUUID(handle)
        if isinstance(actual, bytes):
            actual = actual.decode()
        if actual != uuid:
            raise ValueError("SM GPU UUID identity changed")
        return handle

    def supported(self, uuid):
        handle = self.handle(uuid)
        memory = self.nv.nvmlDeviceGetApplicationsClock(handle, self.nv.NVML_CLOCK_MEM)
        return self.nv.nvmlDeviceGetSupportedGraphicsClocks(handle, memory)

    def lock(self, uuid, mhz):
        self.nv.nvmlDeviceSetGpuLockedClocks(self.handle(uuid), mhz, mhz)

    def reset(self, uuid):
        self.nv.nvmlDeviceResetGpuLockedClocks(self.handle(uuid))

    def sample(self, uuid):
        nv, handle = self.nv, self.handle(uuid)
        return {
            "uuid": uuid, "smMHz": nv.nvmlDeviceGetClockInfo(handle, nv.NVML_CLOCK_SM),
            "memoryMHz": nv.nvmlDeviceGetClockInfo(handle, nv.NVML_CLOCK_MEM),
            "applicationSMMHz": nv.nvmlDeviceGetApplicationsClock(handle, nv.NVML_CLOCK_GRAPHICS),
            "applicationMemoryMHz": nv.nvmlDeviceGetApplicationsClock(handle, nv.NVML_CLOCK_MEM),
            "powerMilliwatts": nv.nvmlDeviceGetPowerUsage(handle),
            "powerLimitMilliwatts": nv.nvmlDeviceGetPowerManagementLimit(handle),
            "temperatureC": nv.nvmlDeviceGetTemperature(handle, nv.NVML_TEMPERATURE_GPU),
            "gpuUtilPercent": nv.nvmlDeviceGetUtilizationRates(handle).gpu,
            "clockEventReasonsMask": nv.nvmlDeviceGetCurrentClocksThrottleReasons(handle),
        }


def prepare(config, uuids, device=None):
    config = validate(config)
    device = device or Device()
    if config["mode"] == "locked":
        for uuid in uuids:
            if config["mhz"] not in device.supported(uuid):
                raise ValueError("unsupported SM frequency for target GPU: " + uuid)
    original = {uuid: device.sample(uuid) for uuid in uuids}
    return {"config": config, "original": original, "writeIntents": [],
            "resetAcknowledged": [], "armed": False, "lastSampleAt": 0}


def arm(state, guard, journal, atomic, device=None):
    sm = state["smClocks"]
    if sm["armed"]:
        return
    device = device or Device()
    for uuid in sm["original"]:
        guard.granted()
        if sm["config"]["mode"] == "locked":
            sm["writeIntents"].append(uuid)
            atomic(journal, state)
            device.lock(uuid, sm["config"]["mhz"])
    sm["armed"] = True
    atomic(journal, state)


def sample(state, output, max_temperature, device=None, now=None):
    sm = state["smClocks"]
    now = time.time() if now is None else now
    device = device or Device()
    values = [device.sample(uuid) for uuid in sm["original"]]
    row = {"at": dt.datetime.fromtimestamp(now, dt.timezone.utc).isoformat(),
           "mode": sm["config"]["mode"], "requestedMHz": sm["config"]["mhz"], "gpus": values}
    with (output / "sm-clocks.jsonl").open("a") as stream:
        stream.write(json.dumps(row, allow_nan=False) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    sm["lastSampleAt"] = now
    for value in values:
        original = sm["original"][value["uuid"]]
        if any(value[key] != original[key] for key in (
                "applicationSMMHz", "applicationMemoryMHz", "powerLimitMilliwatts")):
            raise ValueError("SM calibration changed or encountered foreign application clocks/cap")
        if value["temperatureC"] >= max_temperature:
            raise ValueError("GPU temperature safety limit")
        if (sm["armed"] and sm["config"]["mode"] == "locked" and
                value["smMHz"] > sm["config"]["mhz"]):
            raise ValueError("SM frequency exceeds the requested lock")


def restore(state, guard, journal, atomic, device=None):
    sm = state["smClocks"]
    device = device or Device()
    for uuid in sm["writeIntents"]:
        if uuid in sm["resetAcknowledged"]:
            continue
        guard.ownership()
        device.reset(uuid)
        sm["resetAcknowledged"].append(uuid)
        atomic(journal, state)
    guard.ownership()
    sm["restored"] = True
    sm["restorationVerification"] = "reset-api-acknowledged; original-auto-user-confirmed; no-lock-getter"
    atomic(journal, state)
