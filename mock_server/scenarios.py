from typing import Dict, Any
import asyncio
from datetime import datetime, timedelta

SCENARIOS = {
    "flash_crash": {
        "duration_s": 5,
        "pattern": [
            {"t": 0.0, "price_pct": 0.0},
            {"t": 2.0, "price_pct": -10.0},
            {"t": 5.0, "price_pct": -2.0}
        ]
    },
    "volume_spike": {
        "duration_s": 3,
        "volume_multiplier": 10
    },
    "slow_drift": {
        "duration_s": 60,
        "drift_pct": 5.0
    },
    "high_frequency_burst": {
        "duration_s": 5,
        "tick_rate": 100
    },
    "missing_data": {
        "duration_s": 10,
        "action": "pause"
    },
    "duplicate_events": {
        "count": 3,
        "event_to_duplicate": "last"
    }
}

class ScenarioExecutor:
    def __init__(self, generator):
        self.generator = generator
        self.running_scenario = None

    async def execute_scenario(self, scenario_name: str, params: Dict[str, Any] = None):
        """Execute a predefined scenario"""
        if scenario_name not in SCENARIOS:
            raise ValueError(f"Unknown scenario: {scenario_name}")

        scenario = SCENARIOS[scenario_name]
        self.running_scenario = scenario_name

        if scenario_name == "flash_crash":
            await self._execute_flash_crash(scenario)
        elif scenario_name == "volume_spike":
            await self._execute_volume_spike(scenario)
        elif scenario_name == "slow_drift":
            await self._execute_slow_drift(scenario)
        elif scenario_name == "high_frequency_burst":
            await self._execute_high_frequency_burst(scenario)
        elif scenario_name == "missing_data":
            await self._execute_missing_data(scenario)
        elif scenario_name == "duplicate_events":
            await self._execute_duplicate_events(scenario)

        self.running_scenario = None

    async def _execute_flash_crash(self, scenario: Dict):
        """Price drops 10% in 2 seconds, then recovers partially"""
        start_price = self.generator.current_price
        duration = scenario["duration_s"]
        pattern = scenario["pattern"]

        start_time = datetime.utcnow()

        for i in range(len(pattern) - 1):
            current_point = pattern[i]
            next_point = pattern[i + 1]

            time_diff = next_point["t"] - current_point["t"]
            price_diff = next_point["price_pct"] - current_point["price_pct"]

            steps = int(time_diff * self.generator.tick_rate)

            for step in range(steps):
                progress = step / steps
                price_pct = current_point["price_pct"] + (price_diff * progress)
                new_price = start_price * (1 + price_pct / 100)

                self.generator.current_price = new_price
                await asyncio.sleep(1 / self.generator.tick_rate)

    async def _execute_volume_spike(self, scenario: Dict):
        """Increase volume by multiplier for duration"""
        original_volume_range = self.generator.volume_range
        duration = scenario["duration_s"]
        multiplier = scenario["volume_multiplier"]

        # Increase volume range
        self.generator.volume_range = (
            original_volume_range[0] * multiplier,
            original_volume_range[1] * multiplier
        )

        await asyncio.sleep(duration)

        # Restore original volume
        self.generator.volume_range = original_volume_range

    async def _execute_slow_drift(self, scenario: Dict):
        """Gradual price increase over time"""
        start_price = self.generator.current_price
        duration = scenario["duration_s"]
        drift_pct = scenario["drift_pct"]

        target_price = start_price * (1 + drift_pct / 100)
        steps = duration * self.generator.tick_rate
        price_step = (target_price - start_price) / steps

        for _ in range(int(steps)):
            self.generator.current_price += price_step
            await asyncio.sleep(1 / self.generator.tick_rate)

    async def _execute_high_frequency_burst(self, scenario: Dict):
        """Temporarily increase tick rate"""
        original_tick_rate = self.generator.tick_rate
        duration = scenario["duration_s"]
        new_tick_rate = scenario["tick_rate"]

        self.generator.tick_rate = new_tick_rate

        await asyncio.sleep(duration)

        self.generator.tick_rate = original_tick_rate

    async def _execute_missing_data(self, scenario: Dict):
        """Pause tick generation"""
        duration = scenario["duration_s"]
        self.generator.paused = True

        await asyncio.sleep(duration)

        self.generator.paused = False

    async def _execute_duplicate_events(self, scenario: Dict):
        """Send duplicate event IDs"""
        count = scenario["count"]

        # Wait for next tick
        await asyncio.sleep(1 / self.generator.tick_rate)

        # Get last tick and send it multiple times
        if self.generator.tick_buffer:
            last_tick = self.generator.tick_buffer[-1]
            for _ in range(count - 1):
                # Add duplicate to buffer
                self.generator.tick_buffer.append(last_tick)