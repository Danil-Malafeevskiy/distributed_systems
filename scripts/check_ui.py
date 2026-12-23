"""Browser acceptance check. Requires a running pool with at least 10 nodes."""

import asyncio
from pathlib import Path

from playwright.async_api import async_playwright


async def main():
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page(viewport={"width": 1440, "height": 1100}, device_scale_factor=1)
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        await page.goto("http://localhost:8000")
        await page.wait_for_function("!document.getElementById('start-run').disabled")
        await page.locator("#node-count").fill("10")
        await page.locator("#duration").fill("1")
        async with page.expect_response(
            lambda response: response.url.endswith("/api/runs") and response.request.method == "POST"
        ) as created:
            await page.locator("#start-run").click()
        response = await created.value
        assert response.status == 202
        record = await response.json()
        await page.wait_for_function(
            "id => document.getElementById('run-status').dataset.runId===id && "
            "document.getElementById('run-status').textContent==='Завершён'",
            arg=record["id"],
            timeout=30000,
        )
        await page.wait_for_function("!document.getElementById('start-run').disabled")
        assert "100" in await page.locator("#metric-coverage").inner_text()
        await page.locator("#replay-play").click()
        await page.wait_for_timeout(200)
        await page.locator("#replay-seek").fill("500")
        assert not await page.locator("#replay-controls").is_hidden()
        await page.get_by_role("button", name="Результаты", exact=True).click()
        await page.locator("[data-run]").first.wait_for()
        await page.locator("[data-run]").first.click()
        await page.get_by_role("button", name="Методика", exact=True).click()
        assert await page.get_by_text("Пять конкретных реализаций").is_visible()
        await page.get_by_role("button", name="Эксперимент", exact=True).click()
        output = Path("results/test-artifacts")
        output.mkdir(parents=True, exist_ok=True)
        await page.screenshot(path=str(output / "desktop.png"), full_page=True)
        await page.set_viewport_size({"width": 390, "height": 844})
        await page.wait_for_timeout(300)
        assert await page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
        await page.screenshot(path=str(output / "mobile.png"), full_page=True)
        series_response = await page.request.get("http://localhost:8000/api/series")
        series = await series_response.json()
        if series:
            await page.set_viewport_size({"width": 1440, "height": 1100})
            await page.get_by_role("button", name="Результаты", exact=True).click()
            await page.locator("[data-series]").first.click()
            await page.wait_for_function("document.querySelectorAll('#summary-rows tr').length > 0")
            assert await page.locator("#comparison-results .js-plotly-plot").count() == 4
            await page.screenshot(path=str(output / "comparison.png"), full_page=True)
            response = await page.request.get(f"http://localhost:8000/api/series/{series[0]['id']}/report")
            report_path = output / "offline-report.html"
            report_path.write_bytes(await response.body())
            offline = await browser.new_page(viewport={"width": 1400, "height": 1000})
            offline.on("pageerror", lambda error: errors.append(str(error)))
            await offline.context.set_offline(True)
            await offline.goto(report_path.resolve().as_uri())
            await offline.wait_for_function("document.querySelectorAll('.js-plotly-plot').length === 4")
            assert await offline.locator("#rows tr").count() > 0
            await offline.screenshot(path=str(output / "offline-report.png"), full_page=True)
            await offline.close()
        assert not errors, errors
        print("Browser acceptance checks passed; screenshots in results/test-artifacts")
        await browser.close()


if __name__ == "__main__":
    asyncio.run(main())
