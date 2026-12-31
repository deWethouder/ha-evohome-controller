"""Synthetic frames only. Reuse the isolated module loader with mocked HA and MQTT."""
import json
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
    async def test_paired_round_gets_two_replies_per_setpoint_request(self):
        round_id = "34:100001"
        request = f"RQ --- {round_id} {CTL} --:------ 2309 001 00".split()
        assignments = {"00": round_id}
        rooms = {"00": {"target": 19.5}}
        self.assertIsNone(runtime.round_query_reply(request, CTL, {"01": round_id}, rooms))
        reply = runtime.round_query_reply(request, CTL, assignments, rooms)
        self.assertEqual(reply, f"RP --- {CTL} {round_id} --:------ 2309 003 00079E")
        local = SimpleNamespace(
            status="actief", closed=False, round_answers={}, touch=SimpleNamespace(active=False),
            settings={"enabled": True, "rf_thermostats": assignments},
            site=SITE, rooms=rooms, hass=SimpleNamespace(), topic="test",
        )
        with (patch.object(runtime, "controller_present", AsyncMock(return_value=False)),
              patch.object(runtime.mqtt, "async_publish", AsyncMock()) as publish):
            await runtime.Local.answer_round(local, request, reply)
            await runtime.Local.answer_round(local, request, reply)
            self.assertEqual([json.loads(call.args[2])["msg"] for call in publish.await_args_list],
                             [reply, reply])
