// Optional headless UI smoke test (jsdom).
//
//   npm install jsdom@24
//   node scripts/ui_smoke.js http://127.0.0.1:8000
//
// It reloads the real page, drives the drill through the rendered buttons,
// and checks the two-level ACK, cache, retained-fragment and download views.
let JSDOM;
let VirtualConsole;
try {
  ({ JSDOM, VirtualConsole } = require("jsdom"));
} catch (err) {
  console.error("jsdom not installed; run `npm install jsdom@24` first");
  process.exit(2);
}

const BASE = process.argv[2] || "http://127.0.0.1:8000";
let failures = 0;

function assert(cond, label) {
  if (cond) {
    console.log(`[PASS] ${label}`);
  } else {
    console.error(`[FAIL] ${label}`);
    failures += 1;
  }
}

async function main() {
  const payload = Buffer.from("line A and line B share one MPTCP upload\n".repeat(60));
  const fd = new FormData();
  fd.append("file", new Blob([payload]), "demo.txt");
  fd.append("cache_cap", "2");
  fd.append("piece_size", "128");
  const created = await fetch(BASE + "/api/session", { method: "POST", body: fd });
  assert(created.status === 201, "session created over multipart");

  const html = await (await fetch(BASE + "/")).text();
  const vc = new VirtualConsole();
  vc.on("jsdomError", (e) => console.error("jsdomError", e.message));
  const dom = new JSDOM(html, {
    url: BASE + "/",
    runScripts: "dangerously",
    resources: "usable",
    virtualConsole: vc,
    beforeParse(window) {
      window.fetch = (input, init) => {
        const url = typeof input === "string" ? input : input.url;
        return fetch(url.startsWith("http") ? url : BASE + url, init);
      };
    },
  });
  await new Promise((resolve) => {
    if (dom.window.document.readyState === "complete") resolve();
    else dom.window.addEventListener("load", resolve);
  });
  await new Promise((r) => setTimeout(r, 300));

  const doc = dom.window.document;
  const $ = (sel) => doc.querySelector(sel);
  const text = (sel) => ($(sel) ? $(sel).textContent.trim() : "<missing>");
  const count = (sel) => doc.querySelectorAll(sel).length;

  assert(!$("#drill-area").hidden, "drill area visible with session");
  assert(count(".link-card") === 2, "two link cards rendered");
  assert(text("#metric-data-ack").startsWith("0 B"), "DATA ACK starts at 0");
  assert(/缓存 2/.test(text("#session-pill")), "session pill shows cache cap");

  async function click(selector) {
    const node = doc.querySelector(selector);
    if (!node) throw new Error("missing " + selector);
    node.dispatchEvent(new dom.window.MouseEvent("click", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 220));
  }

  const seqInput = $("#dispatch-seq");
  async function dispatchSeq(link, seq) {
    seqInput.value = String(seq);
    await click(`button[data-link="${link}"][data-op="dispatch"]`);
  }

  await dispatchSeq("A", 1);
  await click('button[data-link="A"][data-op="arrive"]');
  await dispatchSeq("A", 2);
  await click('button[data-link="A"][data-op="arrive"]');
  assert(/2 \/ 2 片/.test(text("#metric-cache")), "cache shows 2/2 from UI clicks");
  assert(/^2 片$/.test(text("#metric-retained")), "sender retains both fragments");

  await dispatchSeq("B", 0);
  await click('button[data-link="B"][data-op="arrive"]');
  assert(/^3 \/ \d+ 片连续/.test(text("#metric-data-ack-sub")),
    "DATA ACK drains cached fragments: " + text("#metric-data-ack-sub"));
  assert(/0 \/ 2 片/.test(text("#metric-cache")), "cache drained after gap filled");

  // Queue three more fragments on A (they are in order, so ordinary
  // "arrive" is not needed before the cut).
  for (const seq of [3, 4, 5]) {
    await dispatchSeq("A", seq);
  }
  assert(/在途：#3 #4 #5/.test(doc.querySelector(".link-card").textContent),
    "three fragments in A's normal in-flight queue");

  await click('button[data-action="cut-a"]');
  assert(/断开/.test(doc.querySelector(".link-card.down .link-head").textContent),
    "link A card marked down");
  const downCard = doc.querySelector(".link-card.down");
  assert(/正常在途/.test(downCard.textContent) && /待放行/.test(downCard.textContent),
    "link card separates normal in-flight from pending old copies");
  assert(/待放行旧副本 3 片/.test(downCard.textContent),
    "cut moved 3 fragments to pending old copies: " + downCard.textContent.trim());

  // Restore A: old copies must remain, but normal in-flight must be empty.
  await click('button[data-link="A"][data-op="toggle"]');
  const upCard = doc.querySelector(".link-card.up .link-head")
    ? doc.querySelector(".link-card.up")
    : null;
  const restored = [...doc.querySelectorAll(".link-card")]
    .find((c) => c.querySelector(".link-name").textContent.includes("A"));
  assert(/在线/.test(restored.textContent), "link A restored");
  assert(/待放行旧副本 3 片/.test(restored.textContent),
    "old copies survive restore");
  assert(/在途：空/.test(restored.textContent), "restored link has no normal in-flight");
  assert(restored.querySelector('button[data-op="release"]'),
    "late release remains available after restore");

  // Converge with ordinary retransmit/arrive until the file is complete.
  for (let i = 0; i < 40; i += 1) {
    const before = await (await fetch(BASE + "/api/state")).json();
    if (before.state.session.complete) break;
    await click('button[data-action="retransmit-both"]').catch(() => {});
    await click('button[data-action="arrive-all-up"]').catch(() => {});
    await new Promise((r) => setTimeout(r, 120));
  }
  let state = await (await fetch(BASE + "/api/state")).json();
  assert(state.state.session.complete, "file completed through ordinary arrivals");
  assert(state.state.ack.links.A.late_count === 3,
    "ordinary traffic never consumed the 3 old copies");
  assert(text("#metric-complete").includes("已拼出"), "file complete shown in UI");
  assert(!$("#download-link").classList.contains("disabled"), "download link enabled");

  const ackBeforeRelease = state.state.ack.data_ack_bytes;
  const dupBeforeRelease = state.state.receiver.duplicates_ignored;
  await click('button[data-link="A"][data-op="release"]');
  state = await (await fetch(BASE + "/api/state")).json();
  assert(state.state.ack.links.A.late_count === 0, "late release drained old copies");
  assert(state.state.ack.data_ack_bytes === ackBeforeRelease,
    "late copies do not advance DATA ACK");
  assert(state.state.receiver.duplicates_ignored > dupBeforeRelease,
    "late copies are deduplicated");
  assert(state.state.session.complete, "file stays complete after late release");

  assert(state.ok && state.state.ack.data_ack_bytes === payload.length,
    "DATA ACK covers whole file");
  const dl = await fetch(BASE + "/download");
  const bytes = Buffer.from(await dl.arrayBuffer());
  assert(bytes.equals(payload), "downloaded bytes match uploaded file");

  dom.window.close();
  if (failures) {
    console.error(`${failures} UI check(s) failed`);
    process.exit(1);
  }
  console.log("UI smoke test done");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
