import asyncio

from spreadlab.engine import NodeEngine
from spreadlab.node import report_state


async def test_final_report_when_completion_coincides_with_timeout():
    class CompletionAtTimeout(asyncio.Event):
        async def wait(self):
            if not engine.finished:
                engine.running = False
                engine.finished = True
                self.set()
                raise TimeoutError
            return await super().wait()

    changed = CompletionAtTimeout()
    engine = NodeEngine(79, changed.set)
    engine.run_id = "finishing"
    engine.running = True
    reports = asyncio.Queue()
    reporter = asyncio.create_task(report_state(engine, changed, reports.put))
    try:
        report = await asyncio.wait_for(reports.get(), timeout=1)
        assert report["run_id"] == engine.run_id
        assert report["finished"] and not report["running"]
        assert not changed.is_set()
    finally:
        reporter.cancel()
        await asyncio.gather(reporter, return_exceptions=True)
