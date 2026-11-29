import assert from "node:assert/strict";
import { chromium } from "playwright";

const target = "http://127.0.0.1:5173/?diagnostics";
const screenshotPath = "/tmp/dor-globe-startup-smoke.png";
const fakeToken = "smoke-only-session-token";

const browser = await chromium.launch({ channel: "chrome", headless: true });
const page = await browser.newPage({ viewport: { width: 1440, height: 1000 } });
const pageErrors: string[] = [];
const shaderLogs: string[] = [];

page.on("pageerror", (error) => pageErrors.push(error.stack ?? error.message));
page.on("console", (message) => {
  const text = message.text();
  if (/shader|webgl|program link|compile failed/i.test(text)) {
    shaderLogs.push(`${message.type()}: ${text}`);
  }
});

try {
  const response = await page.goto(target, { waitUntil: "domcontentloaded", timeout: 20_000 });
  assert.equal(response?.ok(), true, `Expected ${target} to respond successfully`);

  await page.waitForFunction(
    () => {
      const live = (
        window as Window & {
          __dorLive?: { isReady?: boolean; ready?: boolean };
        }
      ).__dorLive;
      return live?.isReady === true || live?.ready === true;
    },
    undefined,
    { timeout: 60_000 },
  );

  await page.waitForFunction(() => document.querySelectorAll(".wr-globe").length > 0, undefined, {
    timeout: 30_000,
  });

  const result = await page.evaluate(() => {
    const live = (
      window as Window & {
        __dorLive?: { isReady?: boolean; ready?: boolean };
      }
    ).__dorLive;
    const buttons = [...document.querySelectorAll<HTMLButtonElement>(".wr-globe")];
    return {
      ready: live?.isReady === true || live?.ready === true,
      rows: document.querySelectorAll(".wr").length,
      globeButtons: buttons.length,
      enabledButtons: buttons.filter((button) => !button.disabled).length,
    };
  });

  assert.equal(result.ready, true, "Expected the diagnostics globe runtime to be ready");
  assert.ok(result.rows > 0, "Expected at least one rendered wire row");
  assert.ok(result.globeButtons > 0, "Expected globe buttons on rows with locations");
  assert.equal(
    result.enabledButtons,
    result.globeButtons,
    "Expected every rendered globe button to be enabled after globe startup",
  );
  assert.deepEqual(pageErrors, [], "Unexpected uncaught browser page errors");
  assert.deepEqual(shaderLogs, [], "Unexpected WebGL shader compile/link diagnostics");

  await page.screenshot({ path: screenshotPath, fullPage: false });

  // Exercise the Start fresh confirmation and cutoff handoff with fake ops
  // responses. This route interception prevents the smoke test from ever
  // submitting a real reset request to a running Dor process.
  const cutoff = Math.floor(Date.now() / 1000);
  let controlCalls = 0;
  let opsPolls = 0;
  let controlRequest: { action: string; token: string; contentType: string } | undefined;
  await page.route("**/ops", async (route) => {
    await route.fulfill({
      status: 200,
      contentType: "text/html",
      body: `<meta name="dor-ops-token" content="${fakeToken}">`,
    });
  });
  await page.route("**/api/ops/control", async (route) => {
    controlCalls++;
    const request = route.request();
    controlRequest = {
      action: request.postDataJSON().action,
      token: request.headers()["x-dor-ops-token"] ?? "",
      contentType: request.headers()["content-type"] ?? "",
    };
    await route.fulfill({
      status: 202,
      contentType: "application/json",
      body: JSON.stringify({
        ok: true,
        news_reset: { id: "smoke-reset", cutoff, state: "pending" },
      }),
    });
  });
  await page.route("**/api/ops", async (route) => {
    opsPolls++;
    const state = controlCalls > 0 ? "done" : "";
    await route.fulfill({
      status: 200,
      contentType: "application/json",
      body: JSON.stringify({
        news_reset: state ? { id: "smoke-reset", cutoff, state } : {},
        sources: {},
        wrong_links: {},
      }),
    });
  });
  const ackEvents: number[] = [];
  page.on("console", (message) => {
    const match = /^DOR_RESET_ACK:(\d+)$/.exec(message.text());
    if (match) ackEvents.push(Number(match[1]));
  });
  await page.addInitScript(() => {
    const original = history.replaceState.bind(history);
    history.replaceState = (state, unused, url) => {
      if (state && typeof state === "object" && "dorResetAt" in state) {
        console.info(`DOR_RESET_ACK:${Number((state as { dorResetAt?: unknown }).dorResetAt)}`);
      }
      original(state, unused, url);
    };
  });

  const uiResponse = await page.goto(target, { waitUntil: "domcontentloaded", timeout: 20_000 });
  assert.equal(uiResponse?.ok(), true, "Expected the UI smoke navigation to succeed");
  const startFresh = page.getByRole("button", { name: "Start fresh", exact: true });
  await startFresh.waitFor({ state: "visible", timeout: 30_000 });
  await startFresh.click();
  await page.getByText("This permanently deletes all stored news", { exact: false }).waitFor();
  assert.equal(controlCalls, 0, "The first click must only open the confirmation");

  await page.getByRole("button", { name: "Permanently delete and start fresh" }).click();
  await page.waitForURL((url) => new URL(url).searchParams.get("since") === String(cutoff), {
    timeout: 15_000,
  });
  await page.getByRole("button", { name: "Clear time filter" }).waitFor({ state: "visible" });
  assert.equal(new URL(page.url()).searchParams.get("since"), String(cutoff));
  assert.equal(
    await page.evaluate(() => Number(history.state?.dorResetAt) || 0),
    cutoff,
    "The reset acknowledgement should survive navigation to the since-filtered URL",
  );
  assert.equal(controlCalls, 1, "The confirmed action should send exactly one fake request");
  assert.deepEqual(controlRequest, {
    action: "news.reset",
    token: fakeToken,
    contentType: "application/json",
  });
  assert.ok(
    ackEvents.includes(cutoff),
    "The completed reset cutoff should be acknowledged in history state",
  );

  const clearNavigation = page.waitForNavigation({ waitUntil: "load", timeout: 15_000 });
  await page.getByRole("button", { name: "Clear time filter" }).click();
  await clearNavigation;
  assert.equal(new URL(page.url()).searchParams.get("since"), null);
  assert.equal(
    await page.evaluate(() => Number(history.state?.dorResetAt) || 0),
    cutoff,
    "Clearing the filter should preserve the reset acknowledgement across reload",
  );
  const pollsAfterClear = opsPolls;
  await page.waitForTimeout(3_500);
  assert.ok(opsPolls > pollsAfterClear, "Expected at least one additional ops poll after clearing");
  assert.equal(
    new URL(page.url()).searchParams.get("since"),
    null,
    "A repeated done journal poll must not restore the cleared since filter",
  );

  console.log(
    JSON.stringify(
      {
        url: target,
        ...result,
        startFresh: {
          firstClickSentNoAction: true,
          confirmedAction: controlRequest,
          actionCount: controlCalls,
          acknowledgedCutoffWrite: ackEvents[0],
          sinceRemovedAfterClear: true,
          sinceStayedRemovedAfterPoll: true,
          historyStatePreserved: true,
        },
        pageErrors,
        shaderLogs,
        screenshot: screenshotPath,
      },
      null,
      2,
    ),
  );
} finally {
  await browser.close();
}
