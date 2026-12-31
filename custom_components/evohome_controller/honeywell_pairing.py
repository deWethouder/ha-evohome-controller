"""HomeController side of a Honeywell room thermostat RF binding."""
from dataclasses import dataclass
import json
import logging
import re
import time

from homeassistant.components import mqtt, websocket_api as ws
from ramses_tx.address import Address
import voluptuous as vol

from .const import DOMAIN
from .language import text
from .local_zones import EMPTY, controller_present

LOGGER = logging.getLogger(__name__)
OFFER_WINDOW = 90
CONFIRM_WINDOW = 12
MAX_REPLIES = 3
REPLY_INTERVAL = 0.6
VALID_TYPES = re.compile(r"(03|12|22|34):[0-9]{6}")
RUNNING = {"waiting", "sending", "confirming", "saving"}


@dataclass
class Binding:
    user: str
    zone: str
    deadline: float
    status: str = "waiting"
    device: str | None = None
    replies: int = 0
    last_reply: float = 0.0

    def expire(self):
        if self.status in {"waiting", "sending", "confirming"} and time.monotonic() >= self.deadline:
            self.status = "no_offer" if self.status == "waiting" else "no_confirmation"


def is_available(runtime):
    if runtime.closed or not runtime.settings["enabled"] or runtime.touch.active or runtime.status != "actief":
        return False
    ramses = runtime.hass.config_entries.async_get_entry(runtime.site["ram_entry"])
    return ramses is not None and ramses.state.value == "loaded"


def offer_device(frame):
    verb, _, source, dest, third, _, size, payload = frame
    if (verb != "I" or not VALID_TYPES.fullmatch(source)
            or (dest, third) not in {(EMPTY, source), ("63:262142", EMPTY)}
            or not size.isdecimal() or int(size) * 2 != len(payload)
            or not re.fullmatch(r"(?:[A-F0-9]{12}){3,5}", payload)):
        return None
    own_hex = Address.convert_to_hex(source)
    parts = [payload[i:i + 12] for i in range(0, len(payload), 12)]
    if not all(part[6:] == own_hex for part in parts):
        return None
    codes = {part[2:6] for part in parts}
    if not {"2309", "30C9", "1FC9"} <= codes <= {"2309", "30C9", "0008", "1FC9", "10E0"}:
        return None
    return source


def is_confirmation(frame, device, controller, zone):
    verb, _, source, dest, third, _, size, payload = frame
    if verb != "I" or source != device or (dest, third) != (controller, EMPTY):
        return False
    if size == "001":
        return payload in ("00", zone)
    return (
        size == "006" and payload[:2] in ("00", zone)
        and payload[2:6] in ("2309", "30C9", "FFFF")
        and payload[6:] == Address.convert_to_hex(device)
    )


def assigned_elsewhere(runtime, device, zone):
    return device in runtime.site["heads"] or any(
        key != zone and source == device
        for sources in (runtime.site["sensors"], runtime.settings.get("rf_thermostats", {}))
        for key, source in sources.items()
    )


async def receive(runtime, frame):
    binding = runtime.honeywell_binding
    binding.expire()
    if binding.status not in RUNNING:
        return
    if not is_available(runtime):
        binding.status = "unavailable"
        return
    controller = runtime.site["controller"]
    if binding.status in {"waiting", "confirming"} and frame[0] == "I" and frame[2] == frame[4]:
        device = offer_device(frame)
        if not device or assigned_elsewhere(runtime, device, binding.zone):
            return
        now = time.monotonic()
        if binding.status == "waiting":
            binding.device = device
            binding.deadline = now + CONFIRM_WINDOW
        elif (device != binding.device or binding.replies >= MAX_REPLIES
              or now - binding.last_reply < REPLY_INTERVAL):
            return
        binding.status = "sending"
        try:
            if await controller_present(runtime, time.time()) or not is_available(runtime):
                binding.status = "unavailable"
                return
            binding.expire()
            if binding.status != "sending" or runtime.honeywell_binding is not binding:
                return
            # The Evohome controller accepts the setpoint binding for the selected zone.
            payload = binding.zone + "2309" + Address.convert_to_hex(controller)
            packet = f"W --- {controller} {device} {EMPTY} 1FC9 006 {payload}"
            binding.replies += 1
            binding.last_reply = time.monotonic()
            binding.status = "confirming"
            await mqtt.async_publish(runtime.hass, runtime.topic, json.dumps({"msg": packet}), qos=0, retain=False)
        except Exception:
            if binding.status in ("sending", "confirming"):
                binding.status = "send_failed"
            LOGGER.exception("Honeywell-koppelantwoord kon niet worden verzonden")
        return

    if binding.status != "confirming" or not is_confirmation(frame, binding.device, controller, binding.zone):
        return
    binding.status = "saving"
    try:
        async with runtime.lock:
            if not is_available(runtime) or assigned_elsewhere(runtime, binding.device, binding.zone):
                binding.status = "unavailable"
                return
            assignments = dict(runtime.settings.get("rf_thermostats", {}))
            assignments[binding.zone] = binding.device
            settings = dict(runtime.settings, rf_thermostats=assignments)
            await runtime.store.async_save(settings)
            runtime.settings = settings
        binding.status = "paired"
    except Exception:
        binding.status = "save_failed"
        LOGGER.exception("Bevestigde Honeywell-koppeling kon niet worden opgeslagen")


@ws.websocket_command({
    vol.Required("type"): "evohome_controller/bind_thermostat",
    vol.Optional("action", default="status"): vol.In(("status", "start", "cancel")),
    vol.Optional("zone"): str,
})
@ws.require_admin
@ws.async_response
async def bind_thermostat(hass, connection, msg):
    runtime = hass.data.get(DOMAIN + "_local")
    message_id = msg["id"]
    if not runtime or runtime.closed:
        connection.send_error(message_id, "unavailable", text(hass, "Evohome Controller is inactive.", "HomeController is niet actief."))
        return
    user = connection.user.id
    action = msg["action"]
    binding = runtime.honeywell_binding
    if binding:
        binding.expire()
        if binding.status in RUNNING and not is_available(runtime):
            binding.status = "unavailable"
    if action == "start":
        zone = msg.get("zone")
        if zone not in runtime.site["names"]:
            connection.send_error(message_id, "invalid", text(hass, "Choose a room first.", "Kies eerst een kamer."))
            return
        if not is_available(runtime):
            connection.send_error(message_id, "unavailable", text(hass, "Local zone control must be active to pair a thermostat.", "De lokale zoneregeling moet actief zijn om te koppelen."))
            return
        if binding and binding.status in RUNNING:
            connection.send_error(message_id, "busy", text(hass, "A Honeywell pairing is already in progress.", "Er loopt al een Honeywell-koppeling."))
            return
        binding = Binding(user, zone, time.monotonic() + OFFER_WINDOW)
        runtime.honeywell_binding = binding
    elif action == "cancel" and binding and binding.user == user and binding.status == "waiting":
        binding.status = "cancelled"

    state = None
    if binding and binding.user == user:
        state = {"zone": binding.zone, "device": binding.device, "status": binding.status,
                 "seconds": max(0, int(binding.deadline - time.monotonic() + 0.999))}
    connection.send_result(message_id, {"zones": runtime.site["names"], "binding": state})
