// What each pipeline step says when someone selects it.
const details = {
  composer: "Cloud Composer is managed Airflow. DAGs set the order of the steps, and IAM service accounts control what each one can reach.",
  storage: "Cloud Storage holds the batch files before they are processed.",
  pubsub: "Pub/Sub takes in events as they happen and passes them on to be processed.",
  dataproc: "Dataproc runs the PySpark jobs that transform the batch files.",
  dataflow: "Dataflow transforms events while they are still moving, instead of waiting for a nightly batch.",
  checks: "Automated checks catch bad data before anyone builds a report on it.",
  bigquery: "BigQuery stores the results. Partitioning and clustering limit how much data a query scans, and merges update rows in place."
};
const links = [["storage", "dataproc"], ["pubsub", "dataflow"], ["dataproc", "checks"], ["dataflow", "checks"], ["checks", "bigquery"]];
const labels = { waiting: "Waiting", running: "Running", failed: "Failed, will retry", done: "Done" };

const dag = document.getElementById("dag");
const svg = document.getElementById("edges");
const runButton = document.getElementById("run");
const statusLine = document.getElementById("status");
const node = id => dag.querySelector(`[data-id="${id}"]`);
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

function setState(ids, state) {
  ids.forEach(id => {
    node(id).dataset.state = state;
    node(id).querySelector("i").textContent = labels[state];
  });
  colorEdges();
}

const paths = links.map(([from, to]) => {
  const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
  svg.append(path);
  return { from, to, path };
});

function colorEdges() {
  paths.forEach(({ from, to, path }) => {
    const a = node(from).dataset.state, b = node(to).dataset.state;
    path.setAttribute("class", b === "running" ? "moving" : a === "done" && b === "done" ? "" : "waiting");
  });
}

// Connect the boxes side to side on wide screens and top to bottom on phones.
function drawEdges() {
  const box = dag.getBoundingClientRect();
  const vertical = window.matchMedia("(max-width: 720px)").matches;
  paths.forEach(({ from, to, path }) => {
    const a = node(from).getBoundingClientRect(), b = node(to).getBoundingClientRect();
    if (vertical) {
      const x1 = a.left + a.width / 2 - box.left, y1 = a.bottom - box.top;
      const x2 = b.left + b.width / 2 - box.left + (a.left + a.width / 2 - b.left - b.width / 2) * 0.35, y2 = b.top - box.top;
      const m = (y1 + y2) / 2;
      path.setAttribute("d", `M${x1} ${y1}C${x1} ${m} ${x2} ${m} ${x2} ${y2}`);
    } else {
      const x1 = a.right - box.left, y1 = a.top + a.height / 2 - box.top;
      const x2 = b.left - box.left, y2 = b.top + b.height / 2 - box.top + (a.top + a.height / 2 - b.top - b.height / 2) * 0.35;
      const m = (x1 + x2) / 2;
      path.setAttribute("d", `M${x1} ${y1}C${m} ${y1} ${m} ${y2} ${x2} ${y2}`);
    }
  });
}

function select(id) {
  dag.querySelectorAll(".node").forEach(n => n.setAttribute("aria-pressed", String(n.dataset.id === id)));
  document.getElementById("detail").textContent = details[id];
}

let running = false;
async function run() {
  if (running) return;
  running = true;
  runButton.setAttribute("aria-disabled", "true");
  runButton.textContent = "Running…";
  setState(["storage", "pubsub", "dataproc", "dataflow", "checks", "bigquery"], "waiting");

  const step = async (ids, message, result = "done") => {
    setState(ids, "running");
    statusLine.textContent = message;
    await wait(1300);
    setState(ids, result);
  };
  await step(["storage", "pubsub"], "Collecting files and events.");
  await step(["dataproc", "dataflow"], "Transforming both streams of data.");
  await step(["checks"], "Checking the data.", "failed");
  statusLine.textContent = "A check failed. Composer will retry it, and nothing loads until it passes.";
  await wait(1800);
  await step(["checks"], "Retrying the checks.");
  await step(["bigquery"], "Checks passed. Loading into BigQuery.");
  statusLine.textContent = "Finished, with one retry. This was a simplified replay, not live data.";

  runButton.textContent = "Run again";
  runButton.removeAttribute("aria-disabled");
  running = false;
}

dag.addEventListener("click", event => {
  const chosen = event.target.closest(".node");
  if (chosen) select(chosen.dataset.id);
});
runButton.addEventListener("click", run);
new ResizeObserver(drawEdges).observe(dag);
document.fonts.ready.then(drawEdges);
setState(["storage", "pubsub", "dataproc", "dataflow", "checks", "bigquery"], "done");
select("composer");
drawEdges();

// Skills: where each one was used. A skill needs an entry here to be selectable.
const places = {
  uplink: "Uplink Works", ipserlabs: "IpserLabs", osu: "Oklahoma State research", tcs: "Tata Consultancy Services",
  pipeline: "GCP pipeline project", insurance: "Insurance management system"
};
const evidence = {
  "Python": { uplink: "Validation, reporting and recurring workflows", ipserlabs: "Automation for data exchange", osu: "Collecting and analyzing experiment data", tcs: "Automating workflows and diagnosing failures" },
  "SQL": { uplink: "Validation and reporting", osu: "Transforming and validating data", tcs: "Tracing data discrepancies", insurance: "Queries for policies and claims" },
  "PySpark": { pipeline: "Batch jobs on Dataproc" },
  "Java": { ipserlabs: "Features for AI agents", osu: "Experiments and benchmarking" },
  "Bash": { uplink: "Automating recurring fixes", tcs: "Workflow and reporting automation" },
  "PowerShell": { uplink: "Automating recurring fixes", tcs: "Workflow and reporting automation" },
  "ETL/ELT": { pipeline: "Batch and streaming pipelines" },
  "Batch processing": { tcs: "Scheduled jobs and batch workflows", pipeline: "Loading files into BigQuery" },
  "Stream processing": { pipeline: "Pub/Sub and Dataflow" },
  "Apache Airflow": { pipeline: "DAGs in Cloud Composer" },
  "Cloud Composer": { pipeline: "Orchestrating every step" },
  "REST APIs": { uplink: "Keeping data reliable across integrations", ipserlabs: "Building integrations and automated tests", tcs: "Diagnosing processing failures" },
  "BigQuery": { pipeline: "Partitioning, clustering and merges" },
  "Dataflow": { pipeline: "Processing data for BigQuery" },
  "Dataproc": { pipeline: "Running PySpark" },
  "Pub/Sub": { pipeline: "Taking in events" },
  "Cloud Storage": { pipeline: "Holding batch files" },
  "AWS": { ipserlabs: "Reliable deployments for containerized workloads" },
  "Microsoft Azure": { tcs: "Migrating 400+ virtual machines from VMware" },
  "Oracle": { tcs: "Diagnosing data discrepancies", insurance: "The application’s database" },
  "SQL Server": { tcs: "Diagnosing data discrepancies" },
  "Data modeling": { insurance: "Relational model for policies, claims and customers" },
  "Validation": { uplink: "Automated data validation", ipserlabs: "Checks in the CI/CD process", osu: "Validating experiment data", tcs: "Database and workflow checks", pipeline: "Automated quality checks" },
  "Root cause analysis": { uplink: "Tracing data-access failures" },
  "Docker": { ipserlabs: "Reliable deployments for containerized workloads" },
  "Kubernetes": { ipserlabs: "Reliable deployments for containerized workloads" },
  "CI/CD": { uplink: "Git-based workflows", ipserlabs: "Automated tests and deployment checks", tcs: "Deployments during modernization" },
  "AI agents": { ipserlabs: "Java-based agent features" }
};

const usedPanel = document.getElementById("used");
const skillButtons = [...document.querySelectorAll(".skill")];
function showSkill(name) {
  skillButtons.forEach(b => b.setAttribute("aria-pressed", String(b.textContent === name)));
  const heading = document.createElement("h3");
  heading.textContent = name;
  const list = document.createElement("ul");
  Object.entries(evidence[name]).forEach(([id, how]) => {
    const item = document.createElement("li"), link = document.createElement("a"), note = document.createElement("span");
    link.href = "#" + id;
    link.textContent = places[id];
    note.textContent = how;
    item.append(link, note);
    list.append(item);
  });
  usedPanel.replaceChildren(heading, list);
}
skillButtons.forEach(b => b.addEventListener("click", () => showSkill(b.textContent)));
showSkill("Python");

// Following a link to a role opens that role first.
usedPanel.addEventListener("click", event => {
  const link = event.target.closest("a");
  const target = link && document.querySelector(link.getAttribute("href"));
  if (target && target.matches("details")) target.open = true;
});

const jobs = [...document.querySelectorAll(".job")];
const toggleAll = document.getElementById("toggle-all");
const labelToggle = () => { toggleAll.textContent = jobs.every(j => j.open) ? "Close all roles" : "Open all roles"; };
toggleAll.addEventListener("click", () => {
  const open = !jobs.every(j => j.open);
  jobs.forEach(j => { j.open = open; });
});
jobs.forEach(j => j.addEventListener("toggle", labelToggle));

const copyButton = document.getElementById("copy");
copyButton.addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText("avoy.mohajan@icloud.com");
    copyButton.textContent = "Email copied";
  } catch {
    copyButton.textContent = "Select the address to copy it";
  }
  setTimeout(() => { copyButton.textContent = "Copy email"; }, 2500);
});
