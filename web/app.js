(() => {
    "use strict";

    const $ = (selector, root = document) => root.querySelector(selector);
    const $$ = (selector, root = document) => Array.from(root.querySelectorAll(selector));

    const KEYWORDS = new Set([
        "pipeline", "source", "description", "filter", "group", "by", "window",
        "tumbling", "sliding", "every", "aggregate", "emit", "where", "sink",
        "log", "stdout", "file", "as", "and", "or", "not", "true", "false"
    ]);
    const FUNCTIONS = new Set([
        "avg", "min", "max", "sum", "count", "stddev",
        "abs", "sqrt", "log", "log10", "exp", "round", "floor", "ceil", "clamp", "pow"
    ]);
    const EVENT_FIELDS = new Set([
        "device_id", "timestamp", "temperature", "humidity", "pressure",
        "vibration", "battery", "rssi", "flow_rate", "co2"
    ]);
    const RESERVED_ALIASES = new Set(["device_id", "timestamp"]);
    const AGGREGATES = new Set(["avg", "min", "max", "sum", "count", "stddev"]);

    const TEMPLATES = [
        {
            key: "high_temp_alerts",
            title: "High-temp alert",
            meta: "tumbling · avg",
            source: `pipeline high_temp_alerts {
    description "Alert when a device sustains high temperature."
    source sensor_events
    filter temperature > 60
    group by device_id
    window tumbling 10s
    aggregate avg(temperature) as avg_temp, max(vibration) as peak_vibration
    emit where avg_temp > 75 and peak_vibration > 1.2
    sink log
}
`
        },
        {
            key: "vibration_spikes",
            title: "Vibration spikes",
            meta: "sliding · max",
            source: `pipeline vibration_spikes {
    description "Flag sustained vibration on rotating equipment."
    source sensor_events
    group by device_id
    window sliding 30s every 5s
    aggregate max(vibration) as peak_vibration
    emit where peak_vibration > 2.4
    sink file("out/vibration.ndjson")
}
`
        },
        {
            key: "fleet_rollup",
            title: "Fleet rollup",
            meta: "tumbling · count",
            source: `pipeline fleet_rollup {
    description "Per-device event counts each minute."
    source sensor_events
    group by device_id
    window tumbling 1m
    aggregate count() as event_count, avg(temperature) as avg_temp
    sink stdout
}
`
        }
    ];

    const PIPELINES = [
        {
            name: "high_temp_alerts",
            status: "warn",
            rate: "24.8k/s",
            steps: ["filter", "10s tumbling", "avg(temp)", "sink log"],
            template: "high_temp_alerts"
        },
        {
            name: "vibration_spikes",
            status: "live",
            rate: "8.2k/s",
            steps: ["30s / 5s", "max(vib)", "emit > 2.4", "sink file"],
            template: "vibration_spikes"
        },
        {
            name: "fleet_rollup",
            status: "live",
            rate: "3.1k/s",
            steps: ["group device", "1m tumbling", "count()", "sink stdout"],
            template: "fleet_rollup"
        }
    ];

    const DEVICES = [
        { id: "sensor-01", temp: 68.2 },
        { id: "sensor-02", temp: 74.1 },
        { id: "sensor-03", temp: 81.6 },
        { id: "sensor-04", temp: 64.8 },
        { id: "sensor-05", temp: 77.3 },
        { id: "sensor-06", temp: 71.5 },
        { id: "sensor-07", temp: 86.2 }
    ];

    const state = {
        view: "overview",
        paused: false,
        theme: "dark",
        chartRange: 60,
        chartData: [],
        chartRand: seeded(7331),
        liveRand: seeded(2026),
        liveTick: 0,
        liveSeconds: 36000,
        kpis: { throughput: 24812, latency: 12, devices: 128, alerts: 7 },
        events: [],
        devices: DEVICES.map(device => ({ ...device })),
        sparks: [],
        lastCompiled: "",
        compiled: null,
        replayPos: 0,
        replayPlaying: false,
        replayTimer: null,
        replayEvents: [],
        replaySpeed: 1,
        cmdkIndex: 0,
        cmdkOpen: false,
        liveBackend: false,
        liveSource: null,
        liveResults: []
    };

    const DEFAULT_SOURCE = TEMPLATES[0].source;
    const RULE_PATTERN = /pipeline\s+([a-z_][a-z0-9_]*)\s*\{/gi;
    const COMMENT_PATTERN = /("(?:\\.|[^"\\])*")|(\/\/[^\n]*|\/\*[\s\S]*?\*\/)/g;
    const TOKEN_PATTERN = /(\/\/[^\n]*|\/\*[\s\S]*?\*\/)|("(?:\\.|[^"\\])*")|(\b\d+(?:\.\d+)?(?:e[+-]?\d+)?(?:ms|s|m|h)?\b)|([a-z_][a-z_0-9]*)/gi;

    function seeded(seed) {
        return () => {
            seed |= 0;
            seed = seed + 0x6D2B79F5 | 0;
            let value = Math.imul(seed ^ seed >>> 15, 1 | seed);
            value = value + Math.imul(value ^ value >>> 7, 61 | value) ^ value;
            return ((value ^ value >>> 14) >>> 0) / 4294967296;
        };
    }

    function clamp(value, min, max) {
        return Math.min(max, Math.max(min, value));
    }

    function escapeHtml(value) {
        return String(value)
            .replace(/&/g, "&amp;")
            .replace(/</g, "&lt;")
            .replace(/>/g, "&gt;")
            .replace(/"/g, "&quot;")
            .replace(/'/g, "&#39;");
    }

    function fmt(value) {
        return Math.round(value).toLocaleString("en-US");
    }

    function icon(name) {
        return `<svg class="icon"><use href="#icon-${name}"></use></svg>`;
    }

    function storeGet(key) {
        try {
            return localStorage.getItem(key);
        } catch {
            return null;
        }
    }

    function storeSet(key, value) {
        try {
            localStorage.setItem(key, value);
        } catch {
            return;
        }
    }

    function lineOf(text, index) {
        return text.slice(0, Math.max(0, index)).split("\n").length;
    }

    function durationMs(value) {
        const match = /^(\d+(?:\.\d+)?)(ms|s|m|h)$/i.exec(value);
        if (!match) {
            return null;
        }
        const amount = Number(match[1]);
        const unit = match[2].toLowerCase();
        const factor = unit === "ms" ? 1 : unit === "s" ? 1000 : unit === "m" ? 60000 : 3600000;
        return amount * factor;
    }

    function formatClock(seconds, milliseconds = false) {
        const total = Math.max(0, seconds);
        const hours = Math.floor(total / 3600) % 24;
        const minutes = Math.floor(total / 60) % 60;
        const secs = Math.floor(total) % 60;
        const base = [hours, minutes, secs].map(part => String(part).padStart(2, "0")).join(":");
        if (!milliseconds) {
            return base;
        }
        return `${base}.${String(Math.floor((total % 1) * 1000)).padStart(3, "0")}`;
    }

    function blankComments(source) {
        return source.replace(COMMENT_PATTERN, (match, stringValue, commentValue) => {
            if (stringValue) {
                return stringValue;
            }
            return commentValue.replace(/[^\n]/g, " ");
        });
    }

    function highlightSource(source) {
        let output = "";
        let lastIndex = 0;
        let match;
        TOKEN_PATTERN.lastIndex = 0;
        while ((match = TOKEN_PATTERN.exec(source)) !== null) {
            output += escapeHtml(source.slice(lastIndex, match.index));
            const token = match[0];
            if (match[1]) {
                output += `<span class="tok-com">${escapeHtml(token)}</span>`;
            } else if (match[2]) {
                output += `<span class="tok-str">${escapeHtml(token)}</span>`;
            } else if (match[3]) {
                output += `<span class="tok-num">${escapeHtml(token)}</span>`;
            } else {
                const lower = token.toLowerCase();
                if (KEYWORDS.has(lower)) {
                    output += `<span class="tok-key">${escapeHtml(token)}</span>`;
                } else if (FUNCTIONS.has(lower)) {
                    output += `<span class="tok-fn">${escapeHtml(token)}</span>`;
                } else {
                    output += `<span class="tok-id">${escapeHtml(token)}</span>`;
                }
            }
            lastIndex = TOKEN_PATTERN.lastIndex;
        }
        output += escapeHtml(source.slice(lastIndex));
        return `${output}\n`;
    }

    function withAlpha(color, alpha) {
        const value = color.trim();
        if (value.startsWith("#")) {
            const hex = value.slice(1);
            const normalized = hex.length === 3 ? hex.split("").map(char => char + char).join("") : hex;
            const number = parseInt(normalized, 16);
            if (!Number.isNaN(number)) {
                const red = number >> 16 & 255;
                const green = number >> 8 & 255;
                const blue = number & 255;
                return `rgba(${red}, ${green}, ${blue}, ${alpha})`;
            }
        }
        if (value.startsWith("rgb")) {
            return value.replace(/rgba?\(([^)]+)\)/, (_, channels) => {
                const parts = channels.split(",").map(part => part.trim()).slice(0, 3);
                return `rgba(${parts.join(", ")}, ${alpha})`;
            });
        }
        return `rgba(69, 230, 255, ${alpha})`;
    }

    function switchView(view) {
        if (!["overview", "dsl", "replay"].includes(view)) {
            return;
        }
        state.view = view;
        $$(".view").forEach(panel => panel.classList.toggle("is-active", panel.dataset.viewPanel === view));
        $$(".nav-item").forEach(item => item.classList.toggle("is-active", item.dataset.view === view));
        try {
            history.replaceState(null, "", `#${view}`);
        } catch {
            location.hash = view;
        }
        if (view === "replay") {
            requestAnimationFrame(updateTimelineGeometry);
        }
        if (view === "dsl") {
            requestAnimationFrame(() => $("#editorInput").focus());
        }
        window.scrollTo({ top: 0, behavior: "smooth" });
    }

    function toast(message) {
        const element = $("#toast");
        element.textContent = message;
        element.classList.add("is-visible");
        clearTimeout(toast.timer);
        toast.timer = setTimeout(() => element.classList.remove("is-visible"), 2800);
    }

    function renderSidebar() {
        const host = $("#sidePipelines");
        host.innerHTML = PIPELINES.map(pipeline => `
            <button class="side-pipeline" data-pipeline="${escapeHtml(pipeline.name)}">
                <span class="dot dot-${pipeline.status}"></span>
                <span>${escapeHtml(pipeline.name)}</span>
                <span>${escapeHtml(pipeline.rate)}</span>
            </button>
        `).join("");
        $$("[data-pipeline]", host).forEach(button => {
            button.addEventListener("click", () => loadPipeline(button.dataset.pipeline));
        });
    }

    function renderPipelines() {
        const host = $("#pipelineList");
        host.innerHTML = PIPELINES.map(pipeline => `
            <button class="pipeline-card" data-open-pipeline="${escapeHtml(pipeline.name)}">
                <span class="pipeline-top">
                    <span class="dot dot-${pipeline.status}"></span>
                    <span class="pipeline-name">${escapeHtml(pipeline.name)}</span>
                    <span class="pipeline-rate">${escapeHtml(pipeline.rate)}</span>
                </span>
                <span class="pipeline-steps">
                    ${pipeline.steps.map((step, index) => `<span class="chip${index === pipeline.steps.length - 1 ? " accent" : ""}">${escapeHtml(step)}</span>`).join("")}
                </span>
            </button>
        `).join("");
        $$("[data-open-pipeline]", host).forEach(button => {
            button.addEventListener("click", () => loadPipeline(button.dataset.openPipeline));
        });
    }

    function loadPipeline(name) {
        const template = TEMPLATES.find(item => item.key === name);
        if (!template) {
            return;
        }
        $("#editorInput").value = template.source;
        refreshEditor();
        compileCurrent(true);
        switchView("dsl");
        toast(`Loaded ${template.title} into the editor.`);
    }

    function renderTemplates() {
        const host = $("#templateList");
        host.innerHTML = TEMPLATES.map(template => `
            <button class="template-btn" data-template="${escapeHtml(template.key)}">
                ${icon("file")}
                <span><strong>${escapeHtml(template.title)}</strong><small>${escapeHtml(template.meta)}</small></span>
            </button>
        `).join("");
        $$("[data-template]", host).forEach(button => {
            button.addEventListener("click", () => {
                const template = TEMPLATES.find(item => item.key === button.dataset.template);
                if (!template) {
                    return;
                }
                $("#editorInput").value = template.source;
                refreshEditor();
                compileCurrent(true);
                toast(`Template loaded: ${template.title}.`);
            });
        });
    }

    function initEditor() {
        const input = $("#editorInput");
        input.value = DEFAULT_SOURCE;
        refreshEditor();
        compileCurrent(true);

        input.addEventListener("input", () => {
            refreshEditor();
            updatePosition();
        });
        input.addEventListener("scroll", syncEditorScroll);
        input.addEventListener("click", updatePosition);
        input.addEventListener("keyup", updatePosition);
        input.addEventListener("select", updatePosition);

        input.addEventListener("keydown", event => {
            if (event.key === "Tab") {
                event.preventDefault();
                const start = input.selectionStart;
                const end = input.selectionEnd;
                input.value = `${input.value.slice(0, start)}    ${input.value.slice(end)}`;
                input.selectionStart = input.selectionEnd = start + 4;
                refreshEditor();
                updatePosition();
            }
            if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
                event.preventDefault();
                compileCurrent();
            }
        });

        $("#formatBtn").addEventListener("click", () => {
            input.value = formatSource(input.value);
            refreshEditor();
            compileCurrent(true);
            toast("Rule formatted.");
        });

        $("#copyBtn").addEventListener("click", async () => {
            try {
                if (navigator.clipboard && window.isSecureContext) {
                    await navigator.clipboard.writeText(input.value);
                } else {
                    input.select();
                    document.execCommand("copy");
                }
                toast("Rule copied to clipboard.");
            } catch {
                toast("Clipboard access is unavailable in this browser.");
            }
        });

        $("#compileBtn").addEventListener("click", () => compileCurrent());
        $("#newPipelineBtn").addEventListener("click", () => {
            input.value = `pipeline new_pipeline {\n    description "Describe the rule."\n    source sensor_events\n    filter temperature > 70\n    sink log\n}\n`;
            refreshEditor();
            switchView("dsl");
            input.focus();
            toast("New pipeline scaffold created.");
        });
    }

    function refreshEditor() {
        const input = $("#editorInput");
        const highlight = $("#editorHighlight");
        const gutter = $("#editorGutter");
        const value = input.value;
        highlight.innerHTML = highlightSource(value);
        const lineCount = value.split("\n").length;
        gutter.textContent = Array.from({ length: lineCount }, (_, index) => index + 1).join("\n");
        $("#dirtyDot").hidden = value === state.lastCompiled;
        syncEditorScroll();
        updatePosition();
    }

    function syncEditorScroll() {
        const input = $("#editorInput");
        const highlight = $("#editorHighlight");
        const gutter = $("#editorGutter");
        highlight.scrollTop = input.scrollTop;
        highlight.scrollLeft = input.scrollLeft;
        gutter.scrollTop = input.scrollTop;
    }

    function updatePosition() {
        const input = $("#editorInput");
        const before = input.value.slice(0, input.selectionStart);
        const lines = before.split("\n");
        $("#editorPosition").textContent = `Ln ${lines.length}, Col ${lines[lines.length - 1].length + 1}`;
    }

    function formatSource(source) {
        const lines = source.replace(/\r\n/g, "\n").split("\n").map(line => line.trim()).filter(Boolean);
        let indent = 0;
        const output = [];
        for (const line of lines) {
            if (line.startsWith("}")) {
                indent = Math.max(0, indent - 1);
            }
            output.push(`${"    ".repeat(indent)}${line}`);
            if (line.endsWith("{")) {
                indent += 1;
            }
        }
        return `${output.join("\n")}\n`;
    }

    function hasUnbalancedBraces(text) {
        let depth = 0;
        let inString = false;
        for (let index = 0; index < text.length; index += 1) {
            const char = text[index];
            if (inString) {
                if (char === "\\") {
                    index += 1;
                } else if (char === '"') {
                    inString = false;
                }
                continue;
            }
            if (char === '"') {
                inString = true;
            } else if (char === "{") {
                depth += 1;
            } else if (char === "}") {
                depth -= 1;
                if (depth < 0) {
                    return true;
                }
            }
        }
        return depth !== 0;
    }

    function extractPipelines(text) {
        const pipelines = [];
        let match;
        RULE_PATTERN.lastIndex = 0;
        while ((match = RULE_PATTERN.exec(text)) !== null) {
            const bodyStart = RULE_PATTERN.lastIndex;
            let depth = 1;
            let index = bodyStart;
            let inString = false;
            for (; index < text.length; index += 1) {
                const char = text[index];
                if (inString) {
                    if (char === "\\") {
                        index += 1;
                    } else if (char === '"') {
                        inString = false;
                    }
                    continue;
                }
                if (char === '"') {
                    inString = true;
                } else if (char === "{") {
                    depth += 1;
                } else if (char === "}") {
                    depth -= 1;
                    if (depth === 0) {
                        break;
                    }
                }
            }
            pipelines.push({
                name: match[1],
                body: text.slice(bodyStart, index),
                start: match.index,
                end: index + 1,
                unclosed: depth !== 0
            });
            if (depth === 0) {
                RULE_PATTERN.lastIndex = index + 1;
            } else {
                break;
            }
        }
        return pipelines;
    }

    function analyze(source) {
        const diagnostics = [];
        const text = source.trim();
        if (!text) {
            return {
                diagnostics: [{ severity: "error", code: "E_EMPTY", message: "Pipeline document is empty.", line: 1 }],
                pipelines: []
            };
        }

        const blanked = blankComments(text);
        if (hasUnbalancedBraces(blanked)) {
            diagnostics.push({ severity: "error", code: "E_SYNTAX", message: "Unbalanced braces in pipeline document.", line: 1 });
        }

        const extracted = extractPipelines(blanked);
        if (extracted.length === 0) {
            diagnostics.push({
                severity: "error",
                code: "E_SYNTAX",
                message: "Expected at least one pipeline block.",
                line: 1
            });
            return { diagnostics, pipelines: [] };
        }

        const names = new Set();
        const pipelines = [];
        for (const pipeline of extracted) {
            if (pipeline.unclosed) {
                diagnostics.push({
                    severity: "error",
                    code: "E_SYNTAX",
                    message: `Pipeline '${pipeline.name}' is missing a closing brace.`,
                    line: lineOf(blanked, pipeline.start)
                });
            }
            if (names.has(pipeline.name)) {
                diagnostics.push({
                    severity: "error",
                    code: "E_DUPLICATE_PIPELINE",
                    message: `Duplicate pipeline name '${pipeline.name}'.`,
                    line: lineOf(blanked, pipeline.start)
                });
            }
            names.add(pipeline.name);
            pipelines.push(analyzePipeline(pipeline, diagnostics, blanked));
        }

        return {
            diagnostics,
            pipelines,
            valid: diagnostics.every(item => item.severity !== "error")
        };
    }

    function analyzePipeline(pipeline, diagnostics, documentText) {
        const body = pipeline.body;
        const line = lineOf(documentText, pipeline.start);
        const info = {
            name: pipeline.name,
            source: null,
            description: null,
            window: null,
            windowLabel: null,
            groupBy: [],
            aggregates: [],
            aliases: [],
            emit: null,
            sink: null
        };

        const sourceMatch = /\bsource\s+([a-z_][a-z0-9_]*)/i.exec(body);
        if (!sourceMatch) {
            diagnostics.push({ severity: "error", code: "E_MISSING_SOURCE", message: `Pipeline '${pipeline.name}' is missing a source clause.`, line });
        } else {
            info.source = sourceMatch[1];
            if (info.source !== "sensor_events") {
                diagnostics.push({
                    severity: "error",
                    code: "E_UNKNOWN_SOURCE",
                    message: `Unknown source '${info.source}'. Expected sensor_events.`,
                    line
                });
            }
        }

        const descriptionMatch = /\bdescription\s+"((?:\\.|[^"\\])*)"/i.exec(body);
        if (descriptionMatch) {
            info.description = descriptionMatch[1];
            if (info.description.length > 280) {
                diagnostics.push({
                    severity: "warning",
                    code: "W_DESCRIPTION_LONG",
                    message: `Description in '${pipeline.name}' is ${info.description.length} characters; keep it under 280.`,
                    line
                });
            }
        }

        const sinkMatch = /\bsink\s+([a-z_][a-z0-9_]*)/i.exec(body);
        if (!sinkMatch) {
            diagnostics.push({ severity: "error", code: "E_MISSING_SINK", message: `Pipeline '${pipeline.name}' is missing a sink clause.`, line });
        } else {
            const sinkName = sinkMatch[1].toLowerCase();
            if (!["log", "stdout", "file"].includes(sinkName)) {
                diagnostics.push({ severity: "error", code: "E_UNKNOWN_SINK", message: `Unknown sink '${sinkName}'.`, line });
            } else if (sinkName === "file") {
                const pathMatch = /\bfile\s*\(\s*"((?:\\.|[^"\\])*)"\s*\)/i.exec(body);
                if (!pathMatch) {
                    diagnostics.push({ severity: "error", code: "E_FILE_PATH", message: "File sink requires a quoted path.", line });
                } else if (!pathMatch[1].trim()) {
                    diagnostics.push({ severity: "error", code: "E_FILE_PATH", message: "File sink path must not be blank.", line });
                } else if (pathMatch[1].length > 4096) {
                    diagnostics.push({ severity: "error", code: "E_FILE_PATH", message: "File sink path exceeds 4096 characters.", line });
                }
                info.sink = "file";
            } else {
                info.sink = sinkName;
            }
        }

        const windowMatch = /\bwindow\s+(tumbling|sliding)\s+([0-9]+(?:\.[0-9]+)?(?:ms|s|m|h))\b(?:\s+every\s+([0-9]+(?:\.[0-9]+)?(?:ms|s|m|h))\b)?/i.exec(body);
        if (/\bwindow\b/i.test(body) && !windowMatch) {
            diagnostics.push({ severity: "error", code: "E_INVALID_WINDOW", message: `Invalid window declaration in '${pipeline.name}'.`, line });
        } else if (windowMatch) {
            const type = windowMatch[1].toLowerCase();
            const size = windowMatch[2];
            const slide = windowMatch[3];
            const sizeMs = durationMs(size);
            const slideMs = slide ? durationMs(slide) : null;
            info.window = { type, size, slide };
            info.windowLabel = slide ? `${type} ${size} every ${slide}` : `${type} ${size}`;
            if (!sizeMs || sizeMs <= 0) {
                diagnostics.push({ severity: "error", code: "E_WINDOW_SIZE", message: "Window size must be greater than zero.", line });
            }
            if (type === "sliding" && !slide) {
                diagnostics.push({ severity: "error", code: "E_SLIDE_REQUIRED", message: "Sliding windows require an every clause.", line });
            }
            if (slideMs !== null && sizeMs !== null) {
                if (slideMs <= 0) {
                    diagnostics.push({ severity: "error", code: "E_SLIDE_SIZE", message: "Window slide must be greater than zero.", line });
                } else if (slideMs > sizeMs) {
                    diagnostics.push({ severity: "error", code: "E_SLIDE_EXCEEDS_WINDOW", message: "Window slide must not exceed window size.", line });
                } else if (slideMs === sizeMs) {
                    diagnostics.push({ severity: "warning", code: "W_SLIDE_EQUALS_WINDOW", message: "Slide equals window size; this behaves like a tumbling window.", line });
                }
            }
        }

        const groupMatch = /\bgroup\s+by\s+([^\n\r}]+)/i.exec(body);
        if (groupMatch) {
            info.groupBy = groupMatch[1].split(",").map(field => field.trim()).filter(Boolean);
            if (info.groupBy.length === 0) {
                diagnostics.push({ severity: "error", code: "E_GROUP_FIELD", message: "Group by requires at least one field.", line });
            }
            for (const field of info.groupBy) {
                if (!/^[a-z_][a-z0-9_]*$/.test(field)) {
                    diagnostics.push({ severity: "error", code: "E_GROUP_FIELD", message: `Invalid group field '${field}'.`, line });
                }
            }
        } else if (/\bgroup\b/i.test(body)) {
            diagnostics.push({ severity: "error", code: "E_GROUP_FIELD", message: "Expected 'group by <field>'.", line });
        }

        const aggregateMatch = /\baggregate\s+([\s\S]*?)(?=\bemit\b|\bsink\b|$)/i.exec(body);
        if (aggregateMatch) {
            const aggregatePattern = /(avg|min|max|sum|count|stddev)\s*\(([^)]*)\)\s+as\s+([a-z_][a-z0-9_]*)/gi;
            let aggregate;
            const seenAliases = new Set();
            while ((aggregate = aggregatePattern.exec(aggregateMatch[1])) !== null) {
                const fn = aggregate[1].toLowerCase();
                const argument = aggregate[2].trim();
                const alias = aggregate[3];
                info.aggregates.push({ fn, argument, alias });
                info.aliases.push(alias);
                if (seenAliases.has(alias)) {
                    diagnostics.push({ severity: "error", code: "E_DUPLICATE_ALIAS", message: `Duplicate aggregate alias '${alias}'.`, line });
                }
                seenAliases.add(alias);
                if (RESERVED_ALIASES.has(alias)) {
                    diagnostics.push({ severity: "error", code: "E_RESERVED_ALIAS", message: `Alias '${alias}' is reserved.`, line });
                }
                if (info.groupBy.includes(alias)) {
                    diagnostics.push({ severity: "error", code: "E_ALIAS_COLLISION", message: `Alias '${alias}' collides with a group field.`, line });
                }
                if (fn === "count") {
                    if (argument && argument.includes(",")) {
                        diagnostics.push({ severity: "error", code: "E_AGGREGATE_ARITY", message: "count accepts zero or one argument.", line });
                    }
                } else if (!argument) {
                    diagnostics.push({ severity: "error", code: "E_AGGREGATE_ARITY", message: `${fn} requires one numeric argument.`, line });
                }
            }
            if (info.aggregates.length === 0) {
                diagnostics.push({ severity: "error", code: "E_INVALID_AGGREGATE", message: "No aggregate expression could be parsed.", line });
            }
        }

        if (info.aggregates.length > 0 && !info.window) {
            diagnostics.push({ severity: "error", code: "E_AGGREGATE_REQUIRES_WINDOW", message: "Aggregates require a window.", line });
        }
        if (info.window && info.aggregates.length === 0) {
            diagnostics.push({ severity: "error", code: "E_WINDOW_REQUIRES_AGGREGATE", message: "Window clauses require an aggregate.", line });
        }
        if (info.groupBy.length > 0 && info.aggregates.length === 0) {
            diagnostics.push({ severity: "error", code: "E_GROUP_REQUIRES_AGGREGATE", message: "Group by requires an aggregate.", line });
        }

        const emitMatch = /\bemit\s+where\s+([^\n\r}]+)/i.exec(body);
        if (/\bemit\b/i.test(body) && !emitMatch) {
            diagnostics.push({ severity: "error", code: "E_EMIT_WHERE", message: "Emit requires a where expression.", line });
        } else if (emitMatch) {
            info.emit = emitMatch[1].trim();
            const known = new Set([...EVENT_FIELDS, ...info.groupBy, ...info.aliases]);
            const identifiers = new Set((info.emit.match(/[a-z_][a-z0-9_]*/gi) || []).map(word => word.toLowerCase()));
            for (const identifier of identifiers) {
                if (KEYWORDS.has(identifier) || FUNCTIONS.has(identifier) || identifier === "true" || identifier === "false") {
                    continue;
                }
                if (!known.has(identifier)) {
                    diagnostics.push({
                        severity: "error",
                        code: "E_UNKNOWN_FIELD",
                        message: `Unknown emit field '${identifier}'.`,
                        line
                    });
                }
            }
        }

        return info;
    }

    function compileCurrent(silent = false) {
        const source = $("#editorInput").value;
        state.lastCompiled = source;
        state.compiled = analyze(source);
        $("#dirtyDot").hidden = true;
        renderDiagnostics(state.compiled);
        renderPlan(state.compiled);
        if (!silent) {
            const errors = state.compiled.diagnostics.filter(item => item.severity === "error").length;
            const warnings = state.compiled.diagnostics.filter(item => item.severity === "warning").length;
            if (errors > 0) {
                toast(`${errors} error${errors === 1 ? "" : "s"} found. Inspect diagnostics.`);
            } else if (warnings > 0) {
                toast(`Compiled with ${warnings} warning${warnings === 1 ? "" : "s"}.`);
            } else {
                toast(`Compiled ${state.compiled.pipelines.length} pipeline${state.compiled.pipelines.length === 1 ? "" : "s"} cleanly.`);
            }
        }
    }

    function renderDiagnostics(result) {
        const badge = $("#compileBadge");
        const list = $("#diagList");
        const errors = result.diagnostics.filter(item => item.severity === "error").length;
        const warnings = result.diagnostics.filter(item => item.severity === "warning").length;
        badge.className = "compile-badge";
        if (errors > 0) {
            badge.classList.add("err");
            badge.textContent = `${errors} error${errors === 1 ? "" : "s"}`;
        } else if (warnings > 0) {
            badge.textContent = `${warnings} warning${warnings === 1 ? "" : "s"}`;
        } else {
            badge.classList.add("ok");
            badge.textContent = "Compiled";
        }

        const status = $("#editorStatus");
        status.textContent = errors > 0 ? `${errors} error${errors === 1 ? "" : "s"}` : "Valid";
        status.style.color = errors > 0 ? "var(--danger)" : "var(--ok)";

        if (result.diagnostics.length === 0) {
            list.innerHTML = `
                <div class="diag-empty">
                    <span class="diag-icon">${icon("check")}</span>
                    <p>No diagnostics. ${result.pipelines.length} pipeline${result.pipelines.length === 1 ? "" : "s"} compiled with no warnings.</p>
                </div>
            `;
            return;
        }

        list.innerHTML = result.diagnostics.map(item => `
            <article class="diag diag-${item.severity}">
                <span class="diag-icon">${icon("alert")}</span>
                <div class="diag-body">
                    <div class="diag-code">${escapeHtml(item.code)}<span>line ${item.line}</span></div>
                    <p>${escapeHtml(item.message)}</p>
                </div>
            </article>
        `).join("");
    }

    function renderPlan(result) {
        const host = $("#planOut");
        const errors = result.diagnostics.some(item => item.severity === "error");
        if (errors || !result.pipelines.length) {
            host.innerHTML = '<p class="plan-empty">Resolve diagnostics to build a pipeline plan.</p>';
            return;
        }
        const pipeline = result.pipelines[0];
        const aggregateLabel = pipeline.aggregates.length
            ? pipeline.aggregates.map(item => `${item.fn}(${item.argument || ""}) as ${item.alias}`).join(", ")
            : "none";
        const rows = [
            ["Pipeline", pipeline.name],
            ["Source", pipeline.source || "sensor_events"],
            ["Window", pipeline.windowLabel || "raw events"],
            ["Group", pipeline.groupBy.length ? pipeline.groupBy.join(", ") : "none"],
            ["Aggregate", aggregateLabel],
            ["Emit", pipeline.emit || "all records"],
            ["Sink", pipeline.sink || "log"]
        ];
        const chips = [
            pipeline.source || "sensor_events",
            pipeline.windowLabel || "no window",
            pipeline.groupBy.length ? `group ${pipeline.groupBy.length}` : "ungrouped",
            pipeline.aggregates.length ? `${pipeline.aggregates.length} aggregate${pipeline.aggregates.length === 1 ? "" : "s"}` : "raw",
            `sink ${pipeline.sink || "log"}`
        ];
        const plan = {
            pipeline: pipeline.name,
            source: pipeline.source,
            window: pipeline.windowLabel,
            groupBy: pipeline.groupBy,
            aggregates: pipeline.aggregates.map(item => `${item.fn}(${item.argument}) as ${item.alias}`),
            emit: pipeline.emit,
            sink: pipeline.sink
        };
        host.innerHTML = `
            <dl class="plan-grid">
                ${rows.map(([key, value]) => `<div class="plan-row"><dt>${escapeHtml(key)}</dt><dd>${escapeHtml(value)}</dd></div>`).join("")}
            </dl>
            <div class="plan-chips">${chips.map(chip => `<span class="chip">${escapeHtml(chip)}</span>`).join("")}</div>
            <pre class="plan-json">${escapeHtml(JSON.stringify(plan, null, 2))}</pre>
        `;
    }

    function makeEvent(seconds, random) {
        const device = state.devices[Math.floor(random() * state.devices.length)];
        const temperature = 62 + random() * 25;
        const vibration = 0.35 + random() * 2.9;
        let status = "ok";
        if (temperature > 86 || vibration > 3.05) {
            status = "drop";
        } else if (temperature > 81 || vibration > 2.55) {
            status = "warn";
        }
        let rule = "fleet_rollup";
        if (temperature > 75) {
            rule = "high_temp_alerts";
        }
        if (vibration > 2.4) {
            rule = "vibration_spikes";
        }
        return { seconds, device: device.id, temperature, vibration, rule, status };
    }

    function initEvents() {
        const random = seeded(8117);
        const events = [];
        for (let index = 0; index < 10; index += 1) {
            events.push(makeEvent(36000 - index * 1.7, random));
        }
        state.events = events;
        state.liveSeconds = events[0].seconds;

        const select = $("#deviceFilter");
        select.innerHTML = '<option value="all">All devices</option>' + state.devices
            .map(device => `<option value="${escapeHtml(device.id)}">${escapeHtml(device.id)}</option>`)
            .join("");
        select.addEventListener("change", renderEvents);
        renderEvents();
    }

    function renderEvents() {
        const filter = $("#deviceFilter").value;
        const host = $("#eventBody");
        const events = state.events.filter(event => filter === "all" || event.device === filter).slice(0, 8);
        if (events.length === 0) {
            host.innerHTML = '<tr><td colspan="6" class="muted">No events match this device filter.</td></tr>';
            return;
        }
        host.innerHTML = events.map(event => {
            const statusClass = event.status === "drop" ? "status-drop" : event.status === "warn" ? "status-warn" : "status-ok";
            return `
                <tr>
                    <td>${formatClock(event.seconds, true)}</td>
                    <td class="device">${escapeHtml(event.device)}</td>
                    <td class="value">${event.temperature.toFixed(1)}°C</td>
                    <td>${event.vibration.toFixed(2)} mm/s</td>
                    <td>${escapeHtml(event.rule)}</td>
                    <td><span class="status ${statusClass}">${event.status}</span></td>
                </tr>
            `;
        }).join("");
    }

    function liveClock(timestampMillis) {
        return (Number(timestampMillis) || 0) / 1000 % 86400;
    }

    function handleLiveInput(payload) {
        if (state.paused || !payload) {
            return;
        }
        const measurements = payload.measurements || {};
        const temperature = Number(measurements.temp ?? measurements.temperature ?? 0);
        const vibration = Number(measurements.vibration ?? 0);
        let status = "ok";
        if (temperature > 86 || vibration > 3.05) {
            status = "drop";
        } else if (temperature > 81 || vibration > 2.55) {
            status = "warn";
        }
        let rule = "fleet_rollup";
        if (temperature > 75) {
            rule = "high_temp_alerts";
        }
        if (vibration > 2.4) {
            rule = "vibration_spikes";
        }
        const item = {
            seconds: liveClock(payload.timestampMillis),
            device: payload.deviceId || "unknown",
            temperature,
            vibration,
            rule,
            status
        };
        state.events.unshift(item);
        state.events = state.events.slice(0, 40);
        state.liveSeconds = item.seconds;

        let device = state.devices.find(entry => entry.id === item.device);
        if (!device) {
            device = { id: item.device, temp: temperature };
            state.devices = state.devices.concat([device]).slice(-16);
            const select = $("#deviceFilter");
            const option = document.createElement("option");
            option.value = item.device;
            option.textContent = item.device;
            select.appendChild(option);
        }
        device.temp = temperature;
        state.kpis.devices = state.devices.length;
        renderEvents();
        renderDevices();
        renderKpis();
    }

    function handleLiveResult(payload) {
        if (state.paused || !payload) {
            return;
        }
        state.liveResults.unshift(payload);
        state.liveResults = state.liveResults.slice(0, 20);
        renderLiveResults();
    }

    function renderLiveResults() {
        const host = $("#liveOutput");
        if (!host) {
            return;
        }
        if (state.liveResults.length === 0) {
            host.innerHTML = '<p class="plan-empty">Waiting for the live engine to emit records.</p>';
            return;
        }
        host.innerHTML = state.liveResults.map(record => {
            const fields = Object.entries(record.values || {}).map(([name, value]) => {
                let text;
                if (typeof value === "number") {
                    text = Number.isInteger(value) ? String(value) : value.toFixed(2);
                } else if (value === null) {
                    text = "null";
                } else {
                    text = String(value);
                }
                return `${name} ${text}`;
            }).join(" · ");
            return `
                <article class="output-item">
                    <strong>${escapeHtml(record.pipeline)}<span>${formatClock(liveClock(record.windowEnd))}</span></strong>
                    <p>${escapeHtml(fields)}</p>
                </article>
            `;
        }).join("");
    }

    async function initLiveBackend() {
        if (!/^https?:$/.test(location.protocol)) {
            return;
        }
        try {
            const response = await fetch("api/stats", { cache: "no-store" });
            if (!response.ok) {
                return;
            }
            const stats = await response.json();
            if (!stats.live) {
                return;
            }
            state.liveBackend = true;
            const panel = $("#liveOutputPanel");
            if (panel) {
                panel.hidden = false;
            }
            const pill = $("#livePill");
            if (pill) {
                pill.innerHTML = '<span class="pulse"></span> Engine live';
            }
            const badge = $("#liveOutputBadge");
            if (badge) {
                badge.textContent = "connected";
                badge.classList.add("ok-badge");
            }
            const source = new EventSource("api/events");
            state.liveSource = source;
            source.addEventListener("open", () => {
                if (badge) {
                    badge.textContent = "connected";
                    badge.classList.add("ok-badge");
                }
            });
            source.addEventListener("input", event => {
                try {
                    handleLiveInput(JSON.parse(event.data));
                } catch (error) {
                    // Ignore malformed frames and keep the stream alive.
                }
            });
            source.addEventListener("result", event => {
                try {
                    handleLiveResult(JSON.parse(event.data));
                } catch (error) {
                    // Ignore malformed frames and keep the stream alive.
                }
            });
            source.addEventListener("error", () => {
                if (badge) {
                    badge.textContent = "reconnecting";
                    badge.classList.remove("ok-badge");
                }
            });
            renderLiveResults();
            toast("Connected to the local ChronoStream engine.");
        } catch (error) {
            // Static demo mode: the page keeps its simulated stream.
        }
    }

    function renderDevices() {
        const host = $("#deviceList");
        host.innerHTML = state.devices.map(device => {
            const level = device.temp >= 85 ? "danger" : device.temp >= 75 ? "warn" : "";
            const width = clamp(device.temp, 0, 100);
            return `
                <div class="device-row">
                    <span class="device-name">${icon("cpu")}${escapeHtml(device.id)}</span>
                    <span class="device-temp">${device.temp.toFixed(1)}°C</span>
                    <span class="device-bar ${level}"><span style="width:${width}%"></span></span>
                </div>
            `;
        }).join("");
    }

    function initSparks() {
        const elements = $$("[data-spark], [data-static-spark]");
        state.sparks = elements.map((element, index) => {
            const random = seeded(1900 + index * 37);
            const values = Array.from({ length: 18 }, () => 18 + random() * 82);
            element.innerHTML = values.map(value => `<span style="height:${value.toFixed(1)}%"></span>`).join("");
            return { element, values };
        });
    }

    function updateSparks() {
        for (const spark of state.sparks) {
            spark.values.shift();
            spark.values.push(16 + state.liveRand() * 84);
            spark.element.innerHTML = spark.values.map(value => `<span style="height:${value.toFixed(1)}%"></span>`).join("");
        }
    }

    function renderKpis() {
        const values = {
            throughput: `${fmt(state.kpis.throughput)}<span> /s</span>`,
            latency: `${Math.round(state.kpis.latency)}<span> ms</span>`,
            devices: `${Math.round(state.kpis.devices)}`,
            alerts: `${Math.round(state.kpis.alerts)}<span> rules</span>`
        };
        for (const [key, markup] of Object.entries(values)) {
            const element = $(`[data-kpi="${key}"]`);
            if (element) {
                element.innerHTML = markup;
            }
        }
    }

    function tickLive() {
        if (state.paused || state.liveBackend) {
            return;
        }
        state.liveTick += 1;
        state.liveSeconds += 1.6;
        state.events.unshift(makeEvent(state.liveSeconds, state.liveRand));
        state.events = state.events.slice(0, 40);
        state.devices = state.devices.map(device => ({
            ...device,
            temp: clamp(device.temp + (state.liveRand() - 0.5) * 1.8, 58, 91)
        }));

        state.kpis.throughput = clamp(state.kpis.throughput + (state.liveRand() - 0.5) * 900, 21800, 27400);
        state.kpis.latency = clamp(state.kpis.latency + (state.liveRand() - 0.5) * 3, 8, 19);
        state.kpis.devices = clamp(state.kpis.devices + (state.liveRand() > 0.75 ? 1 : state.liveRand() < 0.2 ? -1 : 0), 124, 132);
        state.kpis.alerts = clamp(state.kpis.alerts + (state.liveRand() > 0.82 ? 1 : state.liveRand() < 0.25 ? -1 : 0), 4, 11);

        renderEvents();
        renderDevices();
        renderKpis();
        updateSparks();
        advanceChart();
    }

    function makeChartSeries(range) {
        const count = 60;
        const random = seeded(range === 60 ? 411 : range === 300 ? 719 : 927);
        const step = range / (count - 1);
        let value = 24200;
        const end = 36000;
        const data = [];
        for (let index = 0; index < count; index += 1) {
            value = clamp(value + (random() - 0.5) * 780 + Math.sin(index / 6) * 130, 20800, 27400);
            data.push({ t: end - range + index * step, v: value });
        }
        return data;
    }

    function initChart() {
        state.chartData = makeChartSeries(state.chartRange);
        const rangeControl = $("#rangeControl");
        $$("[data-range]", rangeControl).forEach(button => {
            button.addEventListener("click", () => {
                $$("[data-range]", rangeControl).forEach(item => item.classList.toggle("is-active", item === button));
                state.chartRange = Number(button.dataset.range);
                state.chartData = makeChartSeries(state.chartRange);
                $("#chartTooltip").hidden = true;
                drawChart();
            });
        });

        const canvas = $("#throughputChart");
        canvas.addEventListener("mousemove", event => {
            const tooltip = $("#chartTooltip");
            const wrapRect = $(".chart-wrap").getBoundingClientRect();
            const canvasRect = canvas.getBoundingClientRect();
            const localX = event.clientX - wrapRect.left;
            const plotX = event.clientX - canvasRect.left;
            const padLeft = 44;
            const padRight = 14;
            const usable = canvasRect.width - padLeft - padRight;
            if (plotX < padLeft - 8 || plotX > canvasRect.width - padRight + 8) {
                tooltip.hidden = true;
                return;
            }
            const ratio = clamp((plotX - padLeft) / usable, 0, 1);
            const index = Math.round(ratio * (state.chartData.length - 1));
            const point = state.chartData[index];
            const pointX = padLeft + ratio * usable;
            const min = 18000;
            const max = 30000;
            const pointY = 16 + (max - point.v) / (max - min) * (canvasRect.height - 42);
            tooltip.hidden = false;
            tooltip.innerHTML = `<span>${formatClock(point.t)}</span><strong>${fmt(point.v)} /s</strong><span>${point.v > 26000 ? "above threshold" : "nominal"}</span>`;
            tooltip.style.left = `${clamp(localX - 62, 6, wrapRect.width - 138)}px`;
            tooltip.style.top = `${clamp(pointY - 66, 6, canvasRect.height - 70)}px`;
        });
        canvas.addEventListener("mouseleave", () => {
            $("#chartTooltip").hidden = true;
        });

        const redraw = () => drawChart();
        if (window.ResizeObserver) {
            new ResizeObserver(redraw).observe($(".chart-wrap"));
        } else {
            window.addEventListener("resize", redraw);
        }
        drawChart();
    }

    function drawChart() {
        const canvas = $("#throughputChart");
        if (!canvas || !canvas.isConnected) {
            return;
        }
        const rect = canvas.getBoundingClientRect();
        if (rect.width < 20 || rect.height < 20) {
            return;
        }
        const ratio = window.devicePixelRatio || 1;
        canvas.width = Math.round(rect.width * ratio);
        canvas.height = Math.round(rect.height * ratio);
        const context = canvas.getContext("2d");
        context.setTransform(ratio, 0, 0, ratio, 0, 0);

        const styles = getComputedStyle(document.documentElement);
        const accent = styles.getPropertyValue("--accent").trim() || "#45e6ff";
        const warn = styles.getPropertyValue("--warn").trim() || "#ffcb6b";
        const muted = styles.getPropertyValue("--muted").trim() || "#72819b";
        const border = styles.getPropertyValue("--border").trim() || "rgba(148,163,184,.14)";
        const textSoft = styles.getPropertyValue("--text-soft").trim() || "#aab8cd";

        const width = rect.width;
        const height = rect.height;
        const pad = { left: 44, right: 14, top: 16, bottom: 26 };
        const min = 18000;
        const max = 30000;
        const data = state.chartData;
        const xAt = index => pad.left + index / (data.length - 1) * (width - pad.left - pad.right);
        const yAt = value => pad.top + (max - value) / (max - min) * (height - pad.top - pad.bottom);

        context.clearRect(0, 0, width, height);
        context.save();
        context.font = '9px "JetBrains Mono", Consolas, monospace';
        context.lineWidth = 1;
        context.strokeStyle = border;
        context.fillStyle = muted;
        context.textBaseline = "middle";

        for (let index = 0; index <= 4; index += 1) {
            const value = max - index * 3000;
            const y = yAt(value);
            context.beginPath();
            context.moveTo(pad.left, y);
            context.lineTo(width - pad.right, y);
            context.stroke();
            context.textAlign = "right";
            context.fillText(`${Math.round(value / 1000)}k`, pad.left - 9, y);
        }

        const xLabels = [0, Math.floor((data.length - 1) / 3), Math.floor((data.length - 1) * 2 / 3), data.length - 1];
        context.textAlign = "center";
        context.textBaseline = "top";
        for (const index of xLabels) {
            context.fillText(formatClock(data[index].t), xAt(index), height - pad.bottom + 8);
        }

        context.setLineDash([4, 5]);
        context.strokeStyle = withAlpha(warn, 0.55);
        context.beginPath();
        context.moveTo(pad.left, yAt(26000));
        context.lineTo(width - pad.right, yAt(26000));
        context.stroke();
        context.setLineDash([]);

        const area = context.createLinearGradient(0, pad.top, 0, height - pad.bottom);
        area.addColorStop(0, withAlpha(accent, 0.22));
        area.addColorStop(0.72, withAlpha(accent, 0.035));
        area.addColorStop(1, withAlpha(accent, 0));
        context.beginPath();
        context.moveTo(xAt(0), yAt(data[0].v));
        for (let index = 1; index < data.length; index += 1) {
            context.lineTo(xAt(index), yAt(data[index].v));
        }
        context.lineTo(xAt(data.length - 1), height - pad.bottom);
        context.lineTo(xAt(0), height - pad.bottom);
        context.closePath();
        context.fillStyle = area;
        context.fill();

        context.beginPath();
        context.moveTo(xAt(0), yAt(data[0].v));
        for (let index = 1; index < data.length; index += 1) {
            context.lineTo(xAt(index), yAt(data[index].v));
        }
        context.strokeStyle = accent;
        context.lineWidth = 2;
        context.shadowColor = withAlpha(accent, 0.45);
        context.shadowBlur = 12;
        context.stroke();
        context.shadowBlur = 0;

        const last = data[data.length - 1];
        const lastX = xAt(data.length - 1);
        const lastY = yAt(last.v);
        context.beginPath();
        context.arc(lastX, lastY, 7, 0, Math.PI * 2);
        context.fillStyle = withAlpha(accent, 0.15);
        context.fill();
        context.beginPath();
        context.arc(lastX, lastY, 3, 0, Math.PI * 2);
        context.fillStyle = accent;
        context.fill();
        context.strokeStyle = withAlpha(accent, 0.9);
        context.lineWidth = 1;
        context.stroke();

        context.restore();
        context.fillStyle = textSoft;
        context.font = '9px "JetBrains Mono", Consolas, monospace';
    }

    function advanceChart() {
        const step = state.chartRange / 60;
        const last = state.chartData[state.chartData.length - 1];
        const value = clamp(last.v + (state.liveRand() - 0.5) * 760 + Math.sin(state.liveTick / 4) * 120, 20400, 27800);
        state.chartData.push({ t: last.t + step, v: value });
        state.chartData.shift();
        drawChart();
    }

    function applyTheme(theme) {
        state.theme = theme;
        document.documentElement.dataset.theme = theme;
        const button = $("#themeBtn");
        button.title = theme === "dark" ? "Switch to light theme" : "Switch to dark theme";
        requestAnimationFrame(drawChart);
    }

    function buildReplayEvents() {
        const random = seeded(4242);
        const devices = state.devices.map(device => device.id);
        const events = [];
        for (let index = 0; index < 30; index += 1) {
            const device = devices[Math.floor(random() * devices.length)];
            const temperature = 64 + random() * 23;
            const vibration = 0.4 + random() * 2.7;
            const alert = temperature > 80 || vibration > 2.5 || index === 4 || index === 13 || index === 23;
            const rule = temperature >= 78 ? "high_temp_alerts" : vibration >= 2.3 ? "vibration_spikes" : "fleet_rollup";
            events.push({
                offset: index,
                seconds: 36000 + index * 2.4,
                device,
                temperature,
                vibration,
                rule,
                result: alert ? "alert" : "pass"
            });
        }
        return events;
    }

    function initReplay() {
        state.replayEvents = buildReplayEvents();
        const range = $("#replayRange");
        range.max = String(state.replayEvents.length - 1);
        $("#timelineMarkers").innerHTML = state.replayEvents.map((event, index) => `
            <span class="timeline-marker${event.result === "alert" ? " is-alert" : ""}" data-marker="${index}"></span>
        `).join("");

        range.addEventListener("input", () => {
            stopReplay();
            setReplayPosition(Number(range.value));
        });

        $("#replayPlay").addEventListener("click", () => {
            if (state.replayPlaying) {
                stopReplay();
            } else {
                startReplay();
            }
        });
        $("#replayReset").addEventListener("click", () => {
            stopReplay();
            setReplayPosition(0);
            toast("Replay reset to the first ledger offset.");
        });
        $("#replaySpeed").addEventListener("change", event => {
            state.replaySpeed = Number(event.target.value);
            if (state.replayPlaying) {
                stopReplay();
                startReplay();
            }
        });

        setReplayPosition(0);
        requestAnimationFrame(updateTimelineGeometry);
    }

    function setReplayPosition(position) {
        const max = state.replayEvents.length - 1;
        state.replayPos = clamp(position, 0, max);
        $("#replayRange").value = String(state.replayPos);
        updateReplay();
    }

    function updateReplay() {
        const events = state.replayEvents;
        const position = state.replayPos;
        const current = events[position];
        const alertCount = events.slice(0, position + 1).filter(event => event.result === "alert").length;
        const ratio = position / (events.length - 1);

        $("#replayClock").textContent = formatClock(current.seconds, true);
        $("#ledgerReplayed").textContent = `${position + 1} event${position === 0 ? "" : "s"}`;
        $("#timelineProgress").style.width = `${ratio * 100}%`;
        $("#timelineProgress").dataset.ratio = String(ratio);
        $("#timelineCursor").dataset.ratio = String(ratio);
        updateTimelineGeometry();

        $$(".timeline-marker", $("#timelineMarkers")).forEach((marker, index) => {
            marker.classList.toggle("is-passed", index <= position);
            marker.classList.toggle("is-current", index === position);
        });

        $("#replayStats").innerHTML = [
            `${position + 1} / ${events.length} events`,
            `${Math.max(0, Math.floor((position + 1) / 3))} windows closed`,
            `${alertCount} alert${alertCount === 1 ? "" : "s"}`,
            `event-time ${formatClock(current.seconds)}`
        ].map(text => `<span class="chip">${escapeHtml(text)}</span>`).join("");

        const rows = [];
        for (let index = position; index >= Math.max(0, position - 8); index -= 1) {
            const event = events[index];
            const statusClass = event.result === "alert" ? "status-warn" : "status-ok";
            rows.push(`
                <tr>
                    <td>#${String(event.offset + 1).padStart(3, "0")}</td>
                    <td>${formatClock(event.seconds, true)}</td>
                    <td class="device">${escapeHtml(event.device)}</td>
                    <td class="value">${event.temperature.toFixed(1)}°C</td>
                    <td>${escapeHtml(event.rule)}</td>
                    <td><span class="status ${statusClass}">${event.result}</span></td>
                </tr>
            `);
        }
        $("#replayBody").innerHTML = rows.join("");

        const emitted = events.slice(0, position + 1).filter(event => event.result === "alert").slice(-5).reverse();
        if (emitted.length === 0) {
            $("#replayOutput").innerHTML = '<p class="plan-empty">Advance the replay to emit records.</p>';
        } else {
            $("#replayOutput").innerHTML = emitted.map(event => `
                <article class="output-item">
                    <strong>${escapeHtml(event.rule)}<span>offset ${event.offset + 1}</span></strong>
                    <p>${escapeHtml(event.device)} · temp ${event.temperature.toFixed(1)}°C · vibration ${event.vibration.toFixed(2)} mm/s</p>
                </article>
            `).join("");
        }

        const playButton = $("#replayPlay");
        if (state.replayPlaying) {
            playButton.innerHTML = `${icon("pause")} Pause replay`;
        } else {
            playButton.innerHTML = `${icon("play")} Play replay`;
        }
    }

    function updateTimelineGeometry() {
        const timeline = $("#timeline");
        if (!timeline || !timeline.clientWidth) {
            return;
        }
        const width = timeline.clientWidth;
        const usable = Math.max(0, width - 28);
        const offset = 14;
        const events = state.replayEvents;
        const ratio = events.length > 1 ? state.replayPos / (events.length - 1) : 0;
        $$(".timeline-marker", $("#timelineMarkers")).forEach((marker, index) => {
            const markerRatio = events.length > 1 ? index / (events.length - 1) : 0;
            marker.style.left = `${offset + markerRatio * usable}px`;
        });
        $("#timelineProgress").style.width = `${ratio * usable}px`;
        $("#timelineCursor").style.left = `${offset + ratio * usable}px`;
    }

    function startReplay() {
        if (state.replayPos >= state.replayEvents.length - 1) {
            setReplayPosition(0);
        }
        state.replayPlaying = true;
        updateReplay();
        clearInterval(state.replayTimer);
        state.replayTimer = setInterval(() => {
            if (state.replayPos >= state.replayEvents.length - 1) {
                stopReplay();
                toast("Replay reached the end of the ledger.");
                return;
            }
            setReplayPosition(state.replayPos + 1);
        }, 460 / state.replaySpeed);
    }

    function stopReplay() {
        state.replayPlaying = false;
        clearInterval(state.replayTimer);
        state.replayTimer = null;
        updateReplay();
    }

    const COMMANDS = [
        { label: "Go to Overview", hint: "view", icon: "grid", run: () => switchView("overview") },
        { label: "Open DSL Studio", hint: "view", icon: "code", run: () => switchView("dsl") },
        { label: "Open Replay lab", hint: "view", icon: "replay", run: () => switchView("replay") },
        { label: "Load high-temp alert template", hint: "rule", icon: "file", run: () => loadTemplateByKey("high_temp_alerts") },
        { label: "Load vibration spikes template", hint: "rule", icon: "file", run: () => loadTemplateByKey("vibration_spikes") },
        { label: "Load fleet rollup template", hint: "rule", icon: "file", run: () => loadTemplateByKey("fleet_rollup") },
        { label: "Compile current rule", hint: "action", icon: "zap", run: () => { switchView("dsl"); compileCurrent(); } },
        { label: "Toggle theme", hint: "action", icon: "sun", run: () => toggleTheme() },
        { label: "Pause or resume live stream", hint: "action", icon: "pause", run: () => togglePause() }
    ];

    function loadTemplateByKey(key) {
        const template = TEMPLATES.find(item => item.key === key);
        if (template) {
            $("#editorInput").value = template.source;
            refreshEditor();
            compileCurrent(true);
            switchView("dsl");
            toast(`Template loaded: ${template.title}.`);
        }
    }

    function initCommandPalette() {
        const host = document.createElement("div");
        host.className = "cmdk";
        host.id = "cmdk";
        host.hidden = true;
        host.innerHTML = `
            <div class="cmdk-backdrop" data-cmdk-close></div>
            <div class="cmdk-panel" role="dialog" aria-modal="true" aria-label="Command palette">
                <div class="cmdk-search">
                    ${icon("search")}
                    <input id="cmdkInput" type="text" placeholder="Jump to a view, rule, or action…" autocomplete="off" spellcheck="false" aria-label="Search commands">
                    <kbd>Esc</kbd>
                </div>
                <div class="cmdk-results" id="cmdkResults"></div>
                <div class="cmdk-footer">
                    <span><kbd>↑</kbd><kbd>↓</kbd> navigate</span>
                    <span><kbd>↵</kbd> run action</span>
                </div>
            </div>
        `;
        document.body.appendChild(host);

        host.addEventListener("click", event => {
            if (event.target.closest("[data-cmdk-close]")) {
                closeCommandPalette();
            }
        });
        $("#cmdkInput").addEventListener("input", event => {
            state.cmdkIndex = 0;
            renderCommandResults(event.target.value);
        });
        $("#cmdkInput").addEventListener("keydown", event => {
            if (event.key === "ArrowDown") {
                event.preventDefault();
                state.cmdkIndex += 1;
                updateCommandSelection(true);
            } else if (event.key === "ArrowUp") {
                event.preventDefault();
                state.cmdkIndex -= 1;
                updateCommandSelection(true);
            } else if (event.key === "Enter") {
                event.preventDefault();
                executeCommand(state.cmdkIndex);
            } else if (event.key === "Escape") {
                event.preventDefault();
                closeCommandPalette();
            }
        });

        $("#searchTrigger").addEventListener("click", openCommandPalette);
    }

    function filteredCommands(query) {
        const normalized = query.trim().toLowerCase();
        if (!normalized) {
            return COMMANDS;
        }
        return COMMANDS.filter(command => command.label.toLowerCase().includes(normalized) || command.hint.includes(normalized));
    }

    function renderCommandResults(query) {
        const commands = filteredCommands(query);
        state.cmdkIndex = clamp(state.cmdkIndex, 0, Math.max(0, commands.length - 1));
        const host = $("#cmdkResults");
        if (commands.length === 0) {
            host.innerHTML = '<p class="cmdk-empty">No matching commands.</p>';
            return;
        }
        host.innerHTML = commands.map((command, index) => `
            <button class="cmdk-item${index === state.cmdkIndex ? " is-active" : ""}" data-command="${index}">
                ${icon(command.icon)}
                <span>${escapeHtml(command.label)}</span>
                <small>${escapeHtml(command.hint)}</small>
            </button>
        `).join("");
        $$("[data-command]", host).forEach(button => {
            button.addEventListener("click", () => executeCommand(Number(button.dataset.command)));
        });
    }

    function updateCommandSelection(scroll) {
        const commands = filteredCommands($("#cmdkInput").value);
        if (commands.length === 0) {
            return;
        }
        state.cmdkIndex = (state.cmdkIndex + commands.length) % commands.length;
        $$(".cmdk-item", $("#cmdkResults")).forEach((item, index) => {
            const active = index === state.cmdkIndex;
            item.classList.toggle("is-active", active);
            if (active && scroll) {
                item.scrollIntoView({ block: "nearest" });
            }
        });
    }

    function executeCommand(index) {
        const commands = filteredCommands($("#cmdkInput").value);
        const command = commands[index];
        if (!command) {
            return;
        }
        closeCommandPalette();
        command.run();
    }

    function openCommandPalette() {
        state.cmdkOpen = true;
        const host = $("#cmdk");
        host.hidden = false;
        document.body.classList.add("cmdk-open");
        const input = $("#cmdkInput");
        input.value = "";
        state.cmdkIndex = 0;
        renderCommandResults("");
        requestAnimationFrame(() => {
            host.classList.add("is-open");
            input.focus();
        });
    }

    function closeCommandPalette() {
        state.cmdkOpen = false;
        const host = $("#cmdk");
        host.classList.remove("is-open");
        document.body.classList.remove("cmdk-open");
        setTimeout(() => {
            if (!state.cmdkOpen) {
                host.hidden = true;
            }
        }, 160);
    }

    function toggleTheme() {
        applyTheme(state.theme === "dark" ? "light" : "dark");
        storeSet("chronostream-theme", state.theme);
    }

    function togglePause() {
        state.paused = !state.paused;
        const button = $("#pauseBtn");
        const pill = $("#livePill");
        if (state.paused) {
            button.innerHTML = icon("play");
            button.title = "Resume live updates";
            button.setAttribute("aria-label", "Resume live updates");
            pill.classList.add("is-paused");
            pill.innerHTML = '<span class="pulse"></span> Paused';
        } else {
            button.innerHTML = icon("pause");
            button.title = "Pause live updates";
            button.setAttribute("aria-label", "Pause live updates");
            pill.classList.remove("is-paused");
            pill.innerHTML = '<span class="pulse"></span> Live';
        }
        toast(state.paused ? "Live stream paused." : "Live stream resumed.");
    }

    function bindGlobalEvents() {
        $$("[data-view]").forEach(button => {
            if (button.classList.contains("nav-item")) {
                button.addEventListener("click", () => switchView(button.dataset.view));
            }
        });
        $$("[data-go]").forEach(button => {
            button.addEventListener("click", event => {
                if (button.tagName === "A") {
                    event.preventDefault();
                }
                switchView(button.dataset.go);
            });
        });

        $("#themeBtn").addEventListener("click", toggleTheme);
        $("#pauseBtn").addEventListener("click", togglePause);

        document.addEventListener("keydown", event => {
            const target = event.target;
            const editing = target instanceof HTMLElement && (target.matches("input, textarea, select") || target.isContentEditable);
            if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
                event.preventDefault();
                if (state.cmdkOpen) {
                    closeCommandPalette();
                } else {
                    openCommandPalette();
                }
                return;
            }
            if (state.cmdkOpen) {
                return;
            }
            if (editing) {
                return;
            }
            if (event.key === "1") {
                switchView("overview");
            } else if (event.key === "2") {
                switchView("dsl");
            } else if (event.key === "3") {
                switchView("replay");
            }
        });

        window.addEventListener("resize", () => {
            drawChart();
            updateTimelineGeometry();
        });
    }

    function init() {
        const requestedTheme = new URLSearchParams(location.search).get("theme");
        const storedTheme = storeGet("chronostream-theme");
        const initialTheme = requestedTheme === "light" || requestedTheme === "dark"
            ? requestedTheme
            : storedTheme === "light" ? "light" : "dark";
        applyTheme(initialTheme);
        renderSidebar();
        renderPipelines();
        renderTemplates();
        initEvents();
        renderDevices();
        renderKpis();
        initSparks();
        initChart();
        initEditor();
        initReplay();
        initCommandPalette();
        bindGlobalEvents();
        initLiveBackend();
        const shortcut = $(".search-trigger kbd");
        if (shortcut) {
            shortcut.textContent = /Mac|iPhone|iPad|iPod/.test(navigator.platform) ? "⌘K" : "Ctrl K";
        }
        const initialView = location.hash.replace("#", "");
        if (["overview", "dsl", "replay"].includes(initialView)) {
            switchView(initialView);
        }
        setInterval(tickLive, 2200);
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", init);
    } else {
        init();
    }
})();
