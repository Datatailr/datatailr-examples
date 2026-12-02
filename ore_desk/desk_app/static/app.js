// ORE Desk page. Every request URL is relative, because Datatailr serves the app under a path prefix.

const $ = (id) => document.getElementById(id);
const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const COLORS = {"NYMEX:NG": css("--blue"), "NYMEX:CL": css("--yellow"), "ICE:B": css("--purple")};
const NAMES = {"NYMEX:NG": "Henry Hub natural gas", "NYMEX:CL": "WTI crude oil", "ICE:B": "Brent crude oil"};
const SHORT = {"NYMEX:NG": "NG", "NYMEX:CL": "CL", "ICE:B": "B"};
const UNITS = {"NYMEX:NG": "MMBtu", "NYMEX:CL": "bbl", "ICE:B": "bbl"};
const PRODUCTS = {option: "European option", strip: "Option strip", apo: "Average price option", swap: "Swap", swaption: "Swaption"};
const MONTHLY = ["strip", "swap", "swaption"];
const DEFAULTS = {
  expiry: "2025-11-24", exercise: "2025-11-14", start: "2025-10-01", end: "2025-10-31",
  first_month: "2026-01", last_month: "2026-12",
};
const LADDER_SHIFTS = [-50, -40, -30, -20, -10, 0, 10, 20, 30, 40, 50];
const QUANTITY = {"NYMEX:NG": {total: 500000, month: 300000}, "NYMEX:CL": {total: 100000, month: 50000}, "ICE:B": {total: 100000, month: 50000}};

let market = null;
const charts = {};

// ---- helpers

function detailText(body) {
  const detail = body && body.detail;
  if (typeof detail === "string") return detail;
  if (Array.isArray(detail)) {
    return detail.map((item) => {
      // the last part of loc is the field, unless the whole ticket failed its own check
      const field = (item.loc || []).filter((part) => !["body", "ticket"].includes(part) && !(part in PRODUCTS)).pop();
      const text = String(item.msg || "").replace(/^Value error, /, "");
      return field && typeof field === "string" && !text.includes(field) ? `${field}: ${text}` : text;
    }).join(". ");
  }
  return "";
}

async function api(path, options) {
  const response = await fetch(path, options);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(detailText(body) || `The request failed (${response.status}).`);
  return body;
}

const post = (path, body) => api(path, {method: "POST", headers: {"content-type": "application/json"}, body: JSON.stringify(body)});

function number(value, digits) {
  if (value === null || value === undefined || Number.isNaN(value)) return "–";
  const places = digits !== undefined ? digits : (Math.abs(value) >= 1000 ? 0 : 2);
  return value.toLocaleString("en-US", {minimumFractionDigits: places, maximumFractionDigits: places});
}

function signClass(value) {
  return value > 0 ? "up" : value < 0 ? "down" : "";
}

function runTimeText(stamp) {
  const m = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})/.exec(stamp || "");
  return m ? `${m[1]}-${m[2]}-${m[3]} ${m[4]}:${m[5]} UTC` : String(stamp);
}

function cell(row, text, className) {
  const td = document.createElement("td");
  td.textContent = text;
  if (className) td.className = className;
  row.appendChild(td);
  return td;
}

function chart(id, config) {
  if (charts[id]) charts[id].destroy();
  charts[id] = new Chart($(id), config);
  return charts[id];
}

function baseOptions(xTitle, yTitle, legend) {
  const grid = {color: "rgba(48,54,61,.6)"};
  return {
    responsive: true, maintainAspectRatio: false, animation: false,
    interaction: {mode: "index", intersect: false},
    plugins: {legend: {display: Boolean(legend), labels: {boxWidth: 12}}},
    scales: {
      x: {grid, title: {display: Boolean(xTitle), text: xTitle}, ticks: {maxTicksLimit: 8, maxRotation: 0}},
      y: {grid, title: {display: Boolean(yTitle), text: yTitle}},
    },
  };
}

function barColors(values) {
  return values.map((value) => (value >= 0 ? css("--green") : css("--red")));
}

// ---- tabs

const LOADERS = {market: loadMarketPage, book: loadBook, risk: loadRisk};

function showPage(name) {
  document.querySelectorAll(".tab").forEach((tab) => tab.classList.toggle("active", tab.dataset.page === name));
  document.querySelectorAll(".page").forEach((page) => { page.hidden = page.id !== `page-${name}`; });
  if (LOADERS[name]) LOADERS[name]();
}

// ---- pricer

const form = () => $("ticket");
const field = (name) => form().elements[name];

function atmLevel(commodity, isoDate) {
  const curve = market && market.commodities.find((item) => item.name === commodity);
  if (!curve || !curve.forwards.length) return "";
  const point = curve.forwards.find(([expiry]) => expiry >= isoDate) || curve.forwards[curve.forwards.length - 1];
  return Number(point[1].toPrecision(3));
}

function mainDate(product) {
  if (product === "option") return field("expiry").value;
  if (product === "apo") return field("end").value;
  return `${field("first_month").value}-15`;
}

function showFields() {
  const product = field("product").value;
  const commodity = field("commodity").value;
  form().querySelectorAll("label[data-for]").forEach((label) => {
    label.hidden = !label.dataset.for.split(" ").includes(product);
  });
  const unit = UNITS[commodity];
  form().querySelectorAll('[data-unit="price"]').forEach((span) => { span.textContent = `(USD/${unit})`; });
  form().querySelectorAll('[data-unit="quantity"]').forEach((span) => {
    span.textContent = MONTHLY.includes(product) ? `(${unit} for each month)` : `(${unit})`;
  });
}

function setLevels() {
  const product = field("product").value;
  const commodity = field("commodity").value;
  const level = atmLevel(commodity, mainDate(product));
  field("strike").value = level;
  field("fixed_price").value = level;
  field("quantity").value = QUANTITY[commodity][MONTHLY.includes(product) ? "month" : "total"];
}

function readTicket() {
  const product = field("product").value;
  const ticket = {product, commodity: field("commodity").value, quantity: Number(field("quantity").value)};
  form().querySelectorAll("label[data-for]").forEach((label) => {
    if (label.hidden) return;
    const input = label.querySelector("input, select");
    if (input.name === "pay_fixed") ticket.pay_fixed = input.value === "true";
    else ticket[input.name] = input.type === "number" ? Number(input.value) : input.value;
  });
  return ticket;
}

function readBumps(ticket, withForward) {
  const forward = withForward ? Number($("fwd-shift").value) : 0;
  const vol = Number($("vol-shift").value);
  return forward || vol ? [{commodity: ticket.commodity, forward_pct: forward, vol_points: vol}] : [];
}

let pricingTimer = null;
let pricingRun = 0;

function schedulePricing() {
  $("fwd-value").textContent = `${$("fwd-shift").value}%`;
  $("vol-value").textContent = `${$("vol-shift").value} pts`;
  clearTimeout(pricingTimer);
  pricingTimer = setTimeout(priceTicket, 350);
}

function ladderShifts() {
  // the slider position is always one of the points, so the marker is always on the curve
  return [...new Set([...LADDER_SHIFTS, Number($("fwd-shift").value)])].sort((a, b) => a - b);
}

async function priceTicket() {
  const run = ++pricingRun;
  const ticket = readTicket();
  const tiles = document.querySelector("#page-pricer .tiles");
  tiles.classList.add("busy");
  $("ticket-error").textContent = "";
  $("ticket-note").textContent = "";
  $("buckets-box").hidden = true;
  $("buckets-note").textContent = 'Click "Delta by month". The service shifts one forward quote at a time.';
  try {
    const [result, ladder] = await Promise.all([
      post("api/price", {ticket, bumps: readBumps(ticket, true)}),
      post("api/price/ladder", {ticket, bumps: readBumps(ticket, false), shifts_pct: ladderShifts()}),
    ]);
    if (run !== pricingRun) return;  // a newer request is on its way
    showResult(ticket, result);
    drawLadder(ladder.points, Number($("fwd-shift").value), result.price);
  } catch (error) {
    if (run !== pricingRun) return;
    $("ticket-error").textContent = error.message;
    ["t-price", "t-delta", "t-gamma", "t-vega"].forEach((id) => { $(id).textContent = "–"; });
  } finally {
    if (run === pricingRun) tiles.classList.remove("busy");
  }
}

function showResult(ticket, result) {
  const forward = Number($("fwd-shift").value);
  const vol = Number($("vol-shift").value);
  $("t-price").textContent = number(result.price);
  $("t-price").className = `big ${signClass(result.price)}`;
  $("t-price-note").textContent = forward || vol ? `USD, with forward ${forward}% and volatility ${vol} pts` : "USD";
  $("t-delta").textContent = number(result.delta, 0);
  $("t-delta-note").textContent = `${result.unit}, or ${number(result.delta_lots, 1)} futures lots`;
  $("t-gamma").textContent = number(result.gamma, 0);
  $("t-gamma-note").textContent = `${result.unit} for each USD`;
  $("t-vega").textContent = number(result.vega, 0);
  $("trade-xml").textContent = result.trade_xml.replace(/></g, ">\n<");
}

function drawLadder(points, shift, price) {
  const options = baseOptions("Forward shift (%)", "Price (USD)");
  options.scales.x.type = "linear";  // the slider position is an extra point, so the points are not evenly spaced
  chart("ladder-chart", {
    type: "line",
    data: {
      datasets: [
        {data: points.map(([x, y]) => ({x, y})), borderColor: css("--blue"), backgroundColor: "rgba(88,166,255,.12)", fill: true, pointRadius: 0, tension: 0.25},
        {data: [{x: shift, y: price}], borderColor: css("--yellow"), backgroundColor: css("--yellow"), pointRadius: 6, showLine: false},
      ],
    },
    options,
  });
}

async function showBuckets() {
  const ticket = readTicket();
  $("delta-by-month").disabled = true;
  $("buckets-note").textContent = "Computing…";
  try {
    const result = await post("api/price/delta-by-month", {ticket, bumps: readBumps(ticket, true)});
    drawBuckets("buckets-chart", result.buckets, result.unit);
    $("buckets-box").hidden = false;
    $("buckets-note").textContent = `Delta in ${result.unit} against each futures expiry date.`;
  } catch (error) {
    $("buckets-note").textContent = error.message;
  } finally {
    $("delta-by-month").disabled = false;
  }
}

function drawBuckets(id, buckets, unit) {
  const values = buckets.map(([, delta]) => delta);
  chart(id, {
    type: "bar",
    data: {labels: buckets.map(([expiry]) => expiry), datasets: [{data: values, backgroundColor: barColors(values)}]},
    options: baseOptions("Futures expiry", `Delta (${unit})`),
  });
}

async function addToBook() {
  $("ticket-error").textContent = "";
  try {
    const trade = await post("api/book", {ticket: readTicket()});
    $("ticket-note").textContent = `Added ${trade.trade_id} to the book.`;
  } catch (error) {
    $("ticket-error").textContent = error.message;
  }
}

// ---- market

async function loadMarket() {
  if (!market) market = await api("api/market");
  return market;
}

function curveSet(name) {
  const curve = market.commodities.find((item) => item.name === name);
  const points = curve.forwards.slice(0, 60);
  return {label: NAMES[name], data: points.map(([expiry, price]) => ({x: expiry, y: price})), borderColor: COLORS[name], pointRadius: 0, tension: 0.2};
}

async function loadMarketPage() {
  try {
    await loadMarket();
  } catch (error) {
    $("market-error").textContent = error.message;
    return;
  }
  const gas = baseOptions("Futures expiry", "USD/MMBtu");
  chart("gas-chart", {type: "line", data: {datasets: [curveSet("NYMEX:NG")]}, options: gas});
  const oil = baseOptions("Futures expiry", "USD/bbl", true);
  const labels = [...new Set(["NYMEX:CL", "ICE:B"].flatMap((name) => curveSet(name).data.map((p) => p.x)))].sort();
  chart("oil-chart", {type: "line", data: {labels, datasets: [curveSet("NYMEX:CL"), curveSet("ICE:B")].map((set) => ({...set, spanGaps: true}))}, options: oil});
  const vols = baseOptions("Futures contract", "Volatility (%)", true);
  chart("vol-chart", {
    type: "line",
    data: {
      labels: market.commodities[0].atm_vols.map(([label]) => label.replace("c", "")),
      datasets: market.commodities.map((item) => ({
        label: NAMES[item.name], data: item.atm_vols.map(([, vol]) => vol * 100), borderColor: COLORS[item.name], pointRadius: 2, tension: 0.2,
      })),
    },
    options: vols,
  });
}

// ---- book

function terms(ticket) {
  const side = (t) => `${t.position === "long" ? "Long" : "Short"} ${t.option_type}`;
  const fixed = (t) => `${t.pay_fixed ? "Pay" : "Receive"} fixed ${number(t.fixed_price, 2)}`;
  const months = (t) => `contracts ${t.first_month} to ${t.last_month}`;
  switch (ticket.product) {
    case "option": return `${side(ticket)} ${number(ticket.strike, 2)}, expires ${ticket.expiry}`;
    case "strip": return `${side(ticket)} ${number(ticket.strike, 2)}, ${months(ticket)}`;
    case "apo": return `${side(ticket)} ${number(ticket.strike, 2)}, average ${ticket.start} to ${ticket.end}`;
    case "swap": return `${fixed(ticket)}, ${months(ticket)}`;
    default: return `${ticket.position === "long" ? "Long" : "Short"}, ${fixed(ticket).toLowerCase()}, exercise ${ticket.exercise}, swap ${months(ticket)}`;
  }
}

async function loadBook() {
  $("book-error").textContent = "";
  let trades;
  let latest;
  try {
    [trades, latest] = await Promise.all([api("api/book"), api("api/risk/latest")]);
  } catch (error) {
    $("book-error").textContent = error.message;
    return;
  }
  const body = $("book-table").querySelector("tbody");
  body.replaceChildren();
  for (const trade of trades) {
    const ticket = trade.ticket || {};
    const row = document.createElement("tr");
    cell(row, trade.trade_id, "id");
    cell(row, PRODUCTS[ticket.product] || "–");
    cell(row, NAMES[ticket.commodity] || "–");
    if (trade.error) {
      // a saved trade that no longer passes the ticket checks: show why, and keep the remove button
      cell(row, `Not valid: ${trade.error}`, "down");
      cell(row, "–", "num");
    } else {
      cell(row, terms(ticket));
      cell(row, `${number(ticket.quantity, 0)} ${UNITS[ticket.commodity]}${MONTHLY.includes(ticket.product) ? " / month" : ""}`, "num");
    }
    cell(row, trade.added_by);
    cell(row, trade.price === null ? "–" : number(trade.price, 0), `num ${signClass(trade.price)}`);
    const remove = document.createElement("button");
    remove.textContent = "Remove";
    remove.className = "small";
    remove.addEventListener("click", async () => {
      try {
        await api(`api/book/${encodeURIComponent(trade.trade_id)}`, {method: "DELETE"});
      } catch (error) {
        $("book-error").textContent = error.message;
      }
      loadBook();
    });
    cell(row, "").appendChild(remove);
    body.appendChild(row);
  }
  $("book-table").hidden = trades.length === 0;
  $("book-empty").hidden = trades.length !== 0;
  $("book-note").textContent = latest.run_time
    ? `Prices from the risk run of ${runTimeText(latest.run_time)}. A trade added after that run has no price yet.`
    : "No risk run yet. Prices show after the first run.";
}

// ---- risk

let riskRun = null;
let riskPoll = null;

async function loadRisk() {
  $("risk-error").textContent = "";
  try {
    riskRun = await api("api/risk/latest");
  } catch (error) {
    $("risk-error").textContent = error.message;
    return;
  }
  const has = Boolean(riskRun.run_time);
  $("risk-empty").hidden = has;
  $("risk-body").hidden = !has;
  if (!has) { $("risk-note").textContent = "The workflow ORE Desk Nightly Risk runs on weekdays at 22:00 UTC."; return; }
  $("risk-note").textContent = `Run of ${runTimeText(riskRun.run_time)}, ${riskRun.trades.length} trades.`;
  const failed = riskRun.failed || [];
  $("risk-failed").textContent = failed.length
    ? `${failed.length} trade(s) have no price and are not in the totals: ${failed.map((item) => `${item.trade_id} (${item.error})`).join("; ")}`
    : "";
  $("r-total").textContent = number(riskRun.total, 0);
  $("r-total").className = `big ${signClass(riskRun.total)}`;
  for (const name of Object.keys(SHORT)) {
    const block = riskRun.sensitivities.find((item) => item.commodity === name);
    $(`r-delta-${SHORT[name]}`).textContent = block ? number(block.delta_total, 0) : "–";
    $(`r-lots-${SHORT[name]}`).textContent = block ? `${block.unit}, or ${number(block.delta_lots, 0)} futures lots` : "";
  }

  const stress = $("stress-table").querySelector("tbody");
  stress.replaceChildren();
  for (const item of riskRun.stress) {
    const row = document.createElement("tr");
    cell(row, item.scenario);
    cell(row, number(item.total, 0), "num");
    cell(row, number(item.pnl, 0), `num ${signClass(item.pnl)}`);
    stress.appendChild(row);
  }
  const pnl = riskRun.stress.map((item) => item.pnl);
  const stressOptions = baseOptions("", "P&L (USD)");
  chart("stress-chart", {type: "bar", data: {labels: riskRun.stress.map((item) => item.scenario), datasets: [{data: pnl, backgroundColor: barColors(pnl)}]}, options: stressOptions});

  const sens = $("sens-table").querySelector("tbody");
  sens.replaceChildren();
  for (const block of riskRun.sensitivities) {
    const row = document.createElement("tr");
    cell(row, `${NAMES[block.commodity]} (${block.unit})`);
    cell(row, number(block.delta_total, 0), `num ${signClass(block.delta_total)}`);
    cell(row, number(block.delta_lots, 0), "num");
    cell(row, number(block.gamma, 0), "num");
    cell(row, number(block.vega, 0), `num ${signClass(block.vega)}`);
    sens.appendChild(row);
  }

  const trades = $("risk-trades").querySelector("tbody");
  trades.replaceChildren();
  for (const trade of riskRun.trades) {
    const row = document.createElement("tr");
    cell(row, trade.trade_id, "id");
    cell(row, PRODUCTS[trade.product]);
    cell(row, number(trade.price, 0), `num ${signClass(trade.price)}`);
    trades.appendChild(row);
  }
  drawRiskBuckets();
}

function drawRiskBuckets() {
  if (!riskRun || !riskRun.run_time) return;
  const block = riskRun.sensitivities.find((item) => item.commodity === $("risk-commodity").value);
  drawBuckets("risk-buckets-chart", block ? block.delta_by_expiry : [], block ? block.unit : "");
}

async function runNow() {
  const before = riskRun && riskRun.run_time;
  $("risk-error").textContent = "";
  $("run-now").disabled = true;
  try {
    await api("api/risk/run", {method: "POST"});
  } catch (error) {
    $("risk-error").textContent = error.message;
    $("run-now").disabled = false;
    return;
  }
  $("risk-note").textContent = "The run started. This page shows the result when the run ends, in a few minutes.";
  let checks = 0;
  clearInterval(riskPoll);
  riskPoll = setInterval(async () => {
    checks += 1;
    const latest = await api("api/risk/latest").catch(() => null);
    if ((latest && latest.run_time && latest.run_time !== before) || checks >= 120) {
      clearInterval(riskPoll);
      $("run-now").disabled = false;
      loadRisk();
    }
  }, 10000);
}

// ---- start

async function start() {
  Chart.defaults.color = css("--muted");
  Chart.defaults.font.size = 11;
  $("tabs").addEventListener("click", (event) => { if (event.target.dataset.page) showPage(event.target.dataset.page); });
  api("api/me").then((me) => { $("who").textContent = me.user; }).catch(() => {});

  for (const [name, value] of Object.entries(DEFAULTS)) field(name).value = value;
  showFields();
  try {
    await loadMarket();
  } catch (error) {
    $("ticket-error").textContent = error.message;
  }
  setLevels();

  form().addEventListener("input", (event) => {
    if (["product", "commodity"].includes(event.target.name)) { showFields(); setLevels(); }
    schedulePricing();
  });
  form().addEventListener("submit", (event) => event.preventDefault());
  $("fwd-shift").addEventListener("input", schedulePricing);
  $("vol-shift").addEventListener("input", schedulePricing);
  $("reset-bumps").addEventListener("click", () => { $("fwd-shift").value = 0; $("vol-shift").value = 0; schedulePricing(); });
  $("delta-by-month").addEventListener("click", showBuckets);
  $("add-to-book").addEventListener("click", addToBook);
  $("run-now").addEventListener("click", runNow);
  $("risk-commodity").addEventListener("change", drawRiskBuckets);
  priceTicket();
}

document.addEventListener("DOMContentLoaded", start);
