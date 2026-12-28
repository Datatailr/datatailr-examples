"use strict";

const page = document.getElementById("page");
let workflows = null; // names of the deployed workflows, null if the list is not available
let notice = ""; // shown once, above the list
let dirty = false;

// --- helpers ---------------------------------------------------------------

function el(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [name, value] of Object.entries(attributes)) {
    if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
    else if (value !== null && value !== false) node.setAttribute(name, value === true ? "" : value);
  }
  node.append(...children.filter((c) => c !== null));
  return node;
}

async function api(path, options = {}) {
  let answer;
  try {
    answer = await fetch(`api/${path}`, {
      ...options,
      headers: options.body ? { "Content-Type": "application/json" } : {},
    });
  } catch {
    throw new Error("The app did not answer. Make sure that you are connected, then try again.");
  }
  if (answer.status === 204) return null;
  const data = await answer.json().catch(() => null);
  if (!answer.ok) {
    throw new Error(typeof data?.detail === "string" ? data.detail : `The app answered with error ${answer.status}.`);
  }
  return data;
}

// Datatailr treats names as equal if they differ only in case and punctuation.
const normalized = (name) => name.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
// The orchestrator compares names exactly, so a rule needs the exact name.
const deployedName = (name) =>
  workflows?.find((w) => w === name) ?? workflows?.find((w) => normalized(w) === normalized(name));

function nameNote(name) {
  if (workflows === null || name === "" || deployedName(name) === name) return null;
  const exact = deployedName(name);
  return el("span", { class: "error" }, exact ? ` (the exact name is ${exact})` : " (not deployed)");
}

/** A field for a workflow name. It corrects the spelling and tells if no workflow has this name. */
function nameInput(value, attributes) {
  const input = textInput(value, { list: "workflows", ...attributes });
  const note = el("p", { class: "error" });
  input.addEventListener("change", () => {
    input.value = deployedName(input.value.trim()) ?? input.value;
    describe();
  });
  function describe() {
    const name = input.value.trim();
    const exact = deployedName(name);
    if (workflows === null || name === "" || exact === name) note.textContent = "";
    else note.textContent = exact ? `The exact name is ${exact}.` : "No deployed workflow has this name.";
  }
  describe();
  return [input, note];
}

async function loadWorkflows() {
  try {
    workflows = await api("workflows");
  } catch {
    workflows = null; // names can still be typed
  }
  document.getElementById("workflows").replaceChildren(...(workflows ?? []).map((w) => el("option", { value: w })));
}

// --- list ------------------------------------------------------------------

function conditionText(input) {
  const usual = (c) => c.field === "status" && c.value === "finished";
  const others = input.conditions.filter((c) => !usual(c)).map((c) => `${c.field} = ${c.value}`);
  if (!input.conditions.some((c) => c.field === "status")) others.push("any status");
  return others.length ? `, if ${others.join(" and ")}` : "";
}

function ruleRow(saved) {
  if (saved.rule === null || saved.error) {
    return el("tr", {},
      el("td", {}, saved.rule?.job_to_start ?? saved.file),
      el("td", { colspan: 2, class: "error" }, saved.error),
      el("td", { class: "action" }, el("button", { class: "danger", onclick: () => remove(saved) }, "Delete")));
  }
  const { rule } = saved;
  return el("tr", {},
    el("td", {}, el("strong", {}, rule.job_to_start), nameNote(rule.job_to_start)),
    el("td", { "data-label": "after" },
      ...rule.when_all_finished.map((i) => el("p", {}, i.job, nameNote(i.job), conditionText(i)))),
    el("td", { "data-label": "once for each" }, rule.run_key.join(", ")),
    el("td", { class: "action" }, el("a", {
      href: `#/edit/${encodeURIComponent(saved.file)}`, "aria-label": `Change ${rule.job_to_start}`,
    }, "Change")));
}

function changeRow(change) {
  const time = new Date(change.at).toLocaleString([], { dateStyle: "medium", timeStyle: "short" });
  const action = change.action[0].toUpperCase() + change.action.slice(1);
  return el("tr", {},
    el("td", {}, el("time", { datetime: change.at }, time)),
    el("td", {}, change.user),
    el("td", {}, action),
    el("td", {}, change.job));
}

async function showList(isCurrent) {
  const [overview] = await Promise.all([api("rules"), loadWorkflows()]);
  if (!isCurrent()) return;
  const message = el("p", { role: "status" }, notice);
  notice = "";
  const addButton = el("button", { onclick: () => { location.hash = "#/new"; } }, "Add rule");
  const holds = overview.rules.some((r) => r.error);
  page.replaceChildren(
    el("div", { class: "top" }, el("h1", {}, `Workflow rules in ${overview.environment}`),
      el("a", { href: "../workflow-orchestrator/" }, "Show runs"), addButton),
    message,
    ...(holds
      ? [el("p", { class: "error", role: "alert" },
        "New messages wait until each rule with an error is deleted or corrected. No message is lost.")]
      : []),
    overview.rules.length
      ? el("table", {},
        el("thead", {}, el("tr", {},
          el("th", {}, "Start"), el("th", {}, "After these finish"), el("th", {}, "Once for each"),
          el("th", {}, "Action"))),
        el("tbody", {}, ...overview.rules.map(ruleRow)))
      : el("p", {}, "No workflow waits for another one yet. Add a rule to start a workflow when others finish."),
    ...(overview.changes.length
      ? [el("h2", {}, "Recent changes"), el("table", {},
        el("thead", {}, el("tr", {},
          el("th", {}, "Time"), el("th", {}, "Person"), el("th", {}, "Change"), el("th", {}, "Rule for"))),
        el("tbody", {}, ...overview.changes.map(changeRow)))]
      : []),
  );
  document.title = "Workflow Rules";
}

// --- form ------------------------------------------------------------------

function textInput(value, attributes) {
  const input = el("input", { autocomplete: "off", spellcheck: "false", ...attributes });
  input.value = value;
  return input;
}

function conditionLine(condition) {
  const line = el("div", { class: "line condition" },
    textInput(condition.field, { "aria-label": "Message field", placeholder: "field", "data-part": "field" }),
    "=",
    textInput(condition.value, { "aria-label": "Value", placeholder: "value", "data-part": "value" }),
    el("button", { type: "button", class: "link", onclick: () => { line.remove(); dirty = true; } }, "Remove"));
  return line;
}

function inputBlock(input) {
  const conditions = el("div", {}, ...input.conditions.map(conditionLine));
  const [name, note] = nameInput(input.job, { "aria-label": "Workflow that must finish", "data-part": "job" });
  const block = el("div", { class: "input" },
    el("div", { class: "line" }, name,
      el("button", { type: "button", class: "link", onclick: () => { block.remove(); dirty = true; } }, "Remove")),
    note,
    el("div", { class: "conditions" },
      el("span", { class: "muted" }, "if its message contains"),
      conditions,
      el("button", {
        type: "button", class: "link",
        onclick: () => {
          const line = conditionLine({ field: "", value: "" });
          conditions.append(line);
          line.querySelector("input").focus();
        },
      }, "Add condition")));
  return block;
}

const newInput = () => ({ job: "", conditions: [{ field: "status", value: "finished" }] });

/** Reads the form. Marks each empty field and returns null if there is one. */
function readForm(form) {
  const value = (input) => input.value.trim();
  const empty = [...form.querySelectorAll("input")].filter((input) => {
    const invalid = value(input) === "";
    input.setAttribute("aria-invalid", invalid);
    return invalid;
  });
  if (empty.length) {
    empty[0].focus();
    return null;
  }
  const part = (node, name) => value(node.querySelector(`[data-part=${name}]`));
  return {
    job_to_start: value(form.elements.start),
    run_key: value(form.elements.key).split(",").map((f) => f.trim()).filter(Boolean),
    when_all_finished: [...form.querySelectorAll(".input")].map((block) => ({
      job: part(block, "job"),
      conditions: [...block.querySelectorAll(".condition")].map((line) => ({
        field: part(line, "field"), value: part(line, "value"),
      })),
    })),
  };
}

async function showForm(file, isCurrent) {
  let saved = null;
  let rule = { job_to_start: "", run_key: ["date"], when_all_finished: [newInput()] };
  if (file === null) {
    await loadWorkflows();
  } else {
    const [overview] = await Promise.all([api("rules"), loadWorkflows()]);
    saved = overview.rules.find((r) => r.file === file && r.rule);
    if (!saved) throw new Error("This rule does not exist any more.");
    rule = saved.rule;
  }

  if (!isCurrent()) return;
  const inputs = el("div", {}, ...rule.when_all_finished.map(inputBlock));
  const problem = el("p", { class: "error", role: "alert" });
  const save = el("button", { type: "submit" }, "Save rule");
  const [start, startNote] = nameInput(rule.job_to_start, { id: "start", name: "start" });
  const form = el("form", { class: "rule", novalidate: true, oninput: () => { dirty = true; }, onsubmit: submit },
    saved ? null : el("div", { class: "field" }, el("label", { for: "start" }, "Workflow to start"), start, startNote),
    el("h2", {}, "Start after all of these finish"),
    inputs,
    el("button", {
      type: "button", class: "link",
      onclick: () => {
        const block = inputBlock(newInput());
        inputs.append(block);
        block.querySelector("input").focus();
      },
    }, "Add workflow"),
    el("h2", {}, el("label", { for: "key" }, "Run once for each")),
    el("div", { class: "field" },
      textInput(rule.run_key.join(", "), { id: "key", name: "key", "aria-describedby": "key-help" }),
      el("p", { class: "muted", id: "key-help" },
        "Message fields, separated by commas. With “date, product”, the workflow runs once for each product on each date.")),
    problem,
    el("div", { class: "actions" }, save,
      el("button", { type: "button", class: "secondary", onclick: () => { dirty = false; location.hash = "#/"; } }, "Cancel"),
      saved ? el("button", { type: "button", class: "danger", onclick: () => remove(saved, problem) }, "Delete rule") : null));
  if (saved) {
    start.type = "hidden";
    form.append(start);
  }

  async function submit(event) {
    event.preventDefault();
    problem.textContent = "";
    const changed = readForm(form);
    if (changed === null) {
      problem.textContent = "Fill in the marked fields.";
      return;
    }
    if (!changed.when_all_finished.length) {
      problem.textContent = "Add at least one workflow that must finish first.";
      return;
    }
    save.disabled = true;
    try {
      const body = JSON.stringify(changed);
      if (saved) await api(`rules/${encodeURIComponent(file)}?revision=${saved.revision}`, { method: "PUT", body });
      else await api("rules", { method: "POST", body });
      notice = `Saved the rule for ${changed.job_to_start}.`;
      dirty = false;
      location.hash = "#/";
    } catch (error) {
      problem.textContent = error.message;
      save.disabled = false;
    }
  }

  const title = saved ? `Rule for ${rule.job_to_start}` : "Add rule";
  page.replaceChildren(el("div", { class: "top" }, el("h1", {}, title)), form);
  document.title = `${title} – Workflow Rules`;
  if (!saved) start.focus();
}

async function remove(saved, problem) {
  const job = saved.rule?.job_to_start ?? saved.file;
  const dialog = document.getElementById("confirm");
  document.getElementById("confirm-title").textContent = `Delete the rule for ${job}?`;
  document.getElementById("confirm-text").textContent = saved.rule
    ? `${job} no longer starts by itself. The workflow is not deleted.`
    : "The orchestrator cannot use this rule. Other workflows start again when no rule has an error.";
  dialog.returnValue = "no";
  dialog.showModal();
  await new Promise((done) => dialog.addEventListener("close", done, { once: true }));
  if (dialog.returnValue !== "yes") return;
  try {
    await api(`rules/${encodeURIComponent(saved.file)}?revision=${saved.revision}`, { method: "DELETE" });
    notice = `Deleted the rule for ${job}.`;
    dirty = false;
    if (["", "#/"].includes(location.hash)) await route();
    else location.hash = "#/";
  } catch (error) {
    if (problem) problem.textContent = error.message;
    else fail(error);
  }
}

// --- navigation ------------------------------------------------------------

function fail(error) {
  page.replaceChildren(
    el("h1", {}, "Workflow rules"),
    el("p", { class: "error", role: "alert" }, error.message),
    el("button", { class: "secondary", onclick: () => { location.hash = "#/"; route(); } }, "Show all rules"));
}

let current = 0;
async function route() {
  const mine = ++current;
  const isCurrent = () => mine === current; // false if the person already opened another page
  dirty = false;
  const edit = location.hash.match(/^#\/edit\/(.+)$/);
  page.setAttribute("aria-busy", "true");
  try {
    if (location.hash === "#/new") await showForm(null, isCurrent);
    else if (edit) await showForm(decodeURIComponent(edit[1]), isCurrent);
    else await showList(isCurrent);
  } catch (error) {
    if (isCurrent()) fail(error);
  }
  if (isCurrent()) page.removeAttribute("aria-busy");
}

window.addEventListener("hashchange", route);
window.addEventListener("beforeunload", (event) => { if (dirty) event.preventDefault(); });
route();
