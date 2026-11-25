import { Suspense, lazy } from "solid-js";
import { render } from "solid-js/web";
import { App } from "./App";
import "./styles.css";

const ActivityPage = lazy(() =>
  import("./activity/ActivityPage").then((module) => ({ default: module.ActivityPage })),
);
const EvolutionPage = lazy(() =>
  import("./evolution/EvolutionPage").then((module) => ({ default: module.EvolutionPage })),
);

const root = document.getElementById("root");
if (!root) {
  throw new Error("missing #root");
}

const path = location.pathname.replace(/\/+$/, "") || "/";
render(
  () =>
    path === "/activity" ? (
      <Suspense fallback={<div class="activity-boot">Loading processing activity…</div>}>
        <ActivityPage />
      </Suspense>
    ) : path === "/evolution" ? (
      <Suspense fallback={<div class="activity-boot">Loading story evolution…</div>}>
        <EvolutionPage />
      </Suspense>
    ) : (
      <App />
    ),
  root,
);
