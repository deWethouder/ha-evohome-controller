"""Synthetic frames only. Reuse the isolated module loader with mocked HA and MQTT."""
import asyncio
import json
import time
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, patch
from test_touch_transfer import CTL, SITE, NOW, demand, runtime, zones


class Packets(TestCase):
    def test_batch_omits_missing_sample_but_keeps_target(self):
        rooms = {"01": dict(target=16, current=None), "00": dict(target=20, current=19.5)}
        prefix = f" I --- {CTL} --:------ {CTL} "
        self.assertEqual(zones.frames(rooms, SITE), [
            prefix + "1F09 003 FF073F",
            prefix + "2309 006 0007D0010640",
            prefix + "30C9 003 00079E",
        ])
        rooms["01"]["target"] = 22.5
        with self.assertRaises(ValueError):
            zones.frames(rooms, SITE)

    def test_demand_boundaries(self):
        self.assertTrue(demand.packet(CTL, 50).endswith("0008 002 FC64"))
        for bad in (-1, 101, float("nan"), True):
            with self.assertRaises(ValueError):
                demand.packet(CTL, bad)

    def test_head_freshness_and_window(self):
        head = "04:900011"
        site = dict(SITE, heads={head: "01"})
        room = dict(window=False, current=18, target=20, manual=False)
        def calculate(age):
            return demand.calculate(site, {"01": room}, {"demand/"+head: (NOW-age, 50)}, NOW)
        # A report can arrive just over 40 minutes later if one repeat was lost.
        self.assertEqual(calculate(1208), {head: 50})
        self.assertEqual(calculate(2415), {head: 50})
        self.assertEqual(calculate(2459), {head: 50})
        self.assertFalse(calculate(2460))
        self.assertFalse(calculate(-1))
        room["window"] = True
        self.assertFalse(calculate(1))
        room.update(window=False, current=20)
        self.assertFalse(calculate(1))


class DemandForwarding(IsolatedAsyncioTestCase):
    async def test_tolerates_one_missed_repeat_then_expires(self):
        head = "04:900011"
        key = "demand/" + head
        rt = SimpleNamespace(
            site=dict(SITE, heads={head: "00"}),
            settings={"radiators": True, "enabled": True},
            rooms={"00": dict(window=False, current=18, target=20, manual=False)},
            observed={key: (NOW, 50)},
        )
        radiator = demand.Demand(rt)
        radiator.pending = True
        radiator.last = 50
        radiator.at = NOW
        radiator.send = AsyncMock()
        now = NOW + 2415
        clock = SimpleNamespace(time=lambda: now, monotonic=lambda: now)

        with patch.object(demand, "time", clock):
            await radiator.update(valid=True)
            radiator.send.assert_awaited_once_with(50)

            radiator.send.reset_mock()
            rt.observed[key] = (now, 0)
            await radiator.update(valid=True)
            radiator.send.assert_awaited_once_with(0)

            radiator.send.reset_mock()
            rt.observed[key] = (NOW, 50)
            now = NOW + 2460
            await radiator.update(valid=True)
            radiator.send.assert_awaited_once_with(0)


class RoundReplies(IsolatedAsyncioTestCase):
    def setUp(self):
        super().setUp()
        round_id = "34:100001"
        self.request = f"RQ --- {round_id} {CTL} --:------ 2309 001 00".split()
        assignments = {"00": round_id}
        rooms = {"00": {"target": 19.5}}
        self.assertIsNone(runtime.round_query_reply(self.request, CTL, {"01": round_id}, rooms))
        self.reply = runtime.round_query_reply(self.request, CTL, assignments, rooms)
        self.assertEqual(self.reply, f"RP --- {CTL} {round_id} --:------ 2309 003 00079E")
        self.local = runtime.Local.__new__(runtime.Local)
        self.local.__dict__.update(
            status="actief", closed=False, round_answers={}, round_echoes={}, honeywell_binding=None,
            startup_listen_until=0, touch=SimpleNamespace(active=False, mqtt=lambda _: False),
            settings={"enabled": True, "rf_thermostats": assignments},
            site=SITE, rooms=rooms, hass=SimpleNamespace(), topic="test",
        )
        self.sent = []
        self.first = asyncio.Event()
        async def publish(hass, topic, payload, **kwargs):
            self.sent.append((time.monotonic(), json.loads(payload)["msg"]))
            self.first.set()
        for module, attribute, replacement in (
            (runtime, "controller_present", AsyncMock(return_value=False)),
            (runtime.mqtt, "async_publish", publish),
        ):
            mocked = patch.object(module, attribute, replacement)
            mocked.start()
            self.addCleanup(mocked.stop)

    async def test_repeat_waits_for_matching_gateway_echo(self):
        transaction = asyncio.create_task(self.local.answer_round(self.request, self.reply))
        await asyncio.wait_for(self.first.wait(), 1)
        await self.local.answer_round(self.request, self.reply)
        self.assertEqual(len(self.sent), 1)
        await self.local.receive(SimpleNamespace(
            retain=False, payload=json.dumps({"msg": "000 " + self.reply.replace("00079E", "0007D0")}),
        ))
        self.assertFalse(next(iter(self.local.round_echoes.values())).done())
        echo_time = time.monotonic()
        await self.local.receive(SimpleNamespace(
            retain=False, payload=json.dumps({"msg": "000 " + self.reply}),
        ))
        await transaction
        self.assertEqual([frame for _, frame in self.sent], [self.reply, self.reply])
        self.assertGreaterEqual(self.sent[1][0] - echo_time, 0.075)
        self.assertFalse(self.local.round_echoes)

    async def test_missing_echo_still_gets_one_repeat(self):
        await self.local.answer_round(self.request, self.reply)
        self.assertEqual([frame for _, frame in self.sent], [self.reply, self.reply])
        self.assertGreaterEqual(self.sent[1][0] - self.sent[0][0], 0.34)
        self.assertFalse(self.local.round_echoes)
