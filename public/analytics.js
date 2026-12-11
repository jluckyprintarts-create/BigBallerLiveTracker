(() => {
  "use strict";
  const init = () => {
    if (document.getElementById("smartAnalytics")) return;
    const anchor = document.querySelector("h3")?.closest(".card");
    const section = document.createElement("section");
    section.className = "card";
    section.id = "smartAnalytics";
    section.style.cssText = "background:#151d32;border:1px solid #293653;border-radius:14px;padding:15px;margin:12px 0;color:#eef3ff";
    section.innerHTML = `
      <h3 style="margin-top:0">Smart Analytics — Historical Only</h3>
      <div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap">
        <label for="saRange" style="color:#a9b6d0;font-size:12px">Period:</label>
        <select id="saRange" style="background:#0c1425;color:white;border:1px solid #293653;padding:10px;border-radius:8px">
          <option value="7">Last 7 days</option>
          <option value="30" selected>Last 30 days</option>
          <option value="90">Last 90 days</option>
          <option value="all">All history</option>
        </select>
        <span id="saStatus" style="color:#a9b6d0;font-size:12px">Loading saved records…</span>
      </div>
      <div id="saCards" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));gap:10px;margin-top:12px"></div>
      <div style="margin-top:16px">
        <b>Most active hour (Philippine local time)</b>
        <p id="saPeak" style="color:#a9b6d0">Waiting for history…</p>
        <b>Hourly frequency</b>
        <div id="saHours" style="color:#a9b6d0;line-height:1.85;margin-top:6px"></div>
      </div>
      <p style="color:#a9b6d0;font-size:12px;margin-bottom:0">
        Historical descriptions only. Random game outcomes cannot be reliably predicted; this is not betting advice.
      </p>`;
    if (anchor && anchor.parentNode) anchor.parentNode.insertBefore(section, anchor.nextSibling);
    else (document.querySelector("main") || document.body).appendChild(section);

    // Historical observations and browser alerts for newly saved records only.
    const v3 = document.createElement("div");
    v3.id = "smartRecommendationsV3";
    v3.style.cssText = "margin-top:16px;padding-top:14px;border-top:1px solid #293653";
    v3.innerHTML = `
      <h3 style="margin:0 0 8px">Smart Recommendations V3 — Observation Only</h3>
      <p style="color:#a9b6d0;font-size:12px;margin:0 0 10px">Shows historical activity patterns, not winning odds or betting signals. Random outcomes are not predictable from past results.</p>
      <div id="saV3Windows" style="display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:10px"></div>
      <div style="margin-top:12px"><b>Unusual activity monitor</b><div id="saV3Anomaly" style="color:#a9b6d0;font-size:13px;margin-top:6px">Waiting for records…</div></div>
      <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:12px">
        <button id="saV3Notify" type="button" style="background:#2563eb;color:white;border:0;border-radius:8px;padding:9px 12px">Enable & test notifications</button>
        <span id="saV3NotifyStatus" style="color:#a9b6d0;font-size:12px">Notifications off</span>
      </div>`;
    section.appendChild(v3);

    const range = section.querySelector("#saRange");
    const status = section.querySelector("#saStatus");
    const cards = section.querySelector("#saCards");
    const peak = section.querySelector("#saPeak");
    const hoursEl = section.querySelector("#saHours");
    let historical = [];
    const v3Windows = section.querySelector("#saV3Windows");
    const v3Anomaly = section.querySelector("#saV3Anomaly");
    const v3Notify = section.querySelector("#saV3Notify");
    const v3NotifyStatus = section.querySelector("#saV3NotifyStatus");
    let knownIds = new Set();
    let firstLoad = true;

    function manilaHour(value) {
      const parts = new Intl.DateTimeFormat("en-GB", {timeZone:"Asia/Manila", hour:"2-digit", hourCycle:"h23"}).formatToParts(new Date(value));
      return Number(parts.find(x => x.type === "hour")?.value || 0);
    }
    function confidence(n) {
      if (n < 10) return "Low — very small sample";
      if (n < 30) return "Limited — more history needed";
      if (n < 100) return "Moderate sample size";
      return "Larger historical sample";
    }
    function safeCard(title, main, sub) {
      const box = document.createElement("div");
      box.style.cssText = "background:#10182a;padding:11px;border-radius:10px";
      const t = document.createElement("div"); t.style.cssText="color:#a9b6d0;font-size:12px"; t.textContent=title;
      const m = document.createElement("b"); m.style.cssText="display:block;font-size:17px;margin:5px 0"; m.textContent=main;
      const d = document.createElement("div"); d.style.cssText="color:#a9b6d0;font-size:11px;line-height:1.5"; d.textContent=sub;
      box.append(t,m,d); return box;
    }
    function renderV3(rows) {
      v3Windows.replaceChildren();
      const types = ["3 Rolls", "5 Rolls", "Big Win"];
      types.forEach(type => {
        const subset = rows.filter(x => x.type === type);
        const buckets = Array(24).fill(0);
        subset.forEach(x => buckets[manilaHour(x.time)]++);
        const max = Math.max(...buckets);
        const peakHours = max ? buckets.map((n,h)=>({n,h})).filter(x=>x.n===max).map(x=>String(x.h).padStart(2,"0")+":00").join(", ") : "No recorded activity";
        const title = type === "Big Win" ? "Big Win ≥100x" : type;
        const note = subset.length ? `${max} event(s) at busiest hour · ${subset.length} total in selected period · ${confidence(subset.length)}. Descriptive only; not a forecast.` : "No qualifying historical records in this period.";
        v3Windows.appendChild(safeCard(title, peakHours, note));
      });

      const hourly = Array(24).fill(0);
      rows.forEach(x => hourly[manilaHour(x.time)]++);
      const mean = hourly.reduce((a,b)=>a+b,0)/24;
      const variance = hourly.reduce((a,b)=>a+Math.pow(b-mean,2),0)/24;
      const threshold = Math.max(3, mean + 2*Math.sqrt(variance));
      const unusual = hourly.map((n,h)=>({n,h})).filter(x=>x.n>=threshold && x.n>=3).sort((a,b)=>b.n-a.n);
      if (!rows.length) v3Anomaly.textContent = "No records available for analysis.";
      else if (!unusual.length) v3Anomaly.textContent = "No unusually concentrated hourly activity detected in this historical sample.";
      else v3Anomaly.textContent = unusual.slice(0,3).map(x=>`${String(x.h).padStart(2,"0")}:00 — ${x.n} recorded event(s)`).join(" · ") + ". Historical clustering only, not a signal for the next game.";
    }

    function updateNotificationStatus() {
      if (!("Notification" in window)) {
        v3NotifyStatus.textContent = "This browser does not support notifications.";
        v3Notify.disabled = true;
        return;
      }
      const permission = Notification.permission;
      if (permission === "granted") {
        v3NotifyStatus.textContent = "Notifications enabled. New records are checked every 1 minute and 16 seconds while this page is open.";
        v3Notify.textContent = "Send test notification";
      } else if (permission === "denied") {
        v3NotifyStatus.textContent = "Notifications are blocked. Allow them in your browser's site settings, then reload.";
        v3Notify.textContent = "Notifications blocked";
      } else {
        v3NotifyStatus.textContent = "Notifications are off. Tap to enable and test.";
        v3Notify.textContent = "Enable & test notifications";
      }
    }

    function sendTestNotification() {
      if (!("Notification" in window) || Notification.permission !== "granted") return;
      const notice = new Notification("Big Baller Tracker — Test", {
        body: "Notifications are working. New qualifying historical records will be reported while this page is open.",
        tag: "big-baller-notification-test"
      });
      notice.onclick = () => { window.focus(); notice.close(); };
    }

    updateNotificationStatus();
    v3Notify.addEventListener("click", async () => {
      if (!("Notification" in window)) {
        updateNotificationStatus();
        return;
      }
      try {
        if (Notification.permission === "granted") {
          sendTestNotification();
          updateNotificationStatus();
          return;
        }
        if (Notification.permission === "denied") {
          updateNotificationStatus();
          return;
        }
        const permission = await Notification.requestPermission();
        updateNotificationStatus();
        if (permission === "granted") sendTestNotification();
      } catch (error) {
        v3NotifyStatus.textContent = "Could not request permission: " + error.message;
      }
    });

    const duration = ms => {
      const mins = Math.max(0, Math.round(ms / 60000));
      const days = Math.floor(mins / 1440);
      const hrs = Math.floor((mins % 1440) / 60);
      const rem = mins % 60;
      return (days ? days + "d " : "") + (hrs ? hrs + "h " : "") + rem + "m";
    };

    function normalize(payload) {
      const rows = Array.isArray(payload) ? payload : (payload?.records || payload?.data || []);
      return rows.flatMap((r, i) => {
        const time = r.settled_at || r.settledAt || r.started_at || r.startedAt ||
                     r.created_at || r.createdAt;
        if (!time || !Number.isFinite(new Date(time).getTime())) return [];
        const three = r.three_rolls === true || r.is_three_rolls === true || r.isThreeRolls === true;
        const five = r.five_rolls === true || r.is_five_rolls === true || r.isFiveRolls === true;
        const big = r.big_win === true || r.is_big_win === true || r.bigWin === true ||
          Number(r.big_win_multiplier || r.bigWinMultiplier || 0) >= 100 ||
          Number(r.multiplier || 0) >= 100;
        const id = String(r.id ?? r.event_id ?? i);
        const events = [];
        if (three) events.push({id, time, type:"3 Rolls"});
        if (five) events.push({id, time, type:"5 Rolls"});
        if (big) events.push({id:id + "-big", time, type:"Big Win"});
        return events;
      });
    }

    function avgInterval(list) {
      const times = list.map(x => new Date(x.time).getTime()).sort((a,b) => a-b);
      if (times.length < 2) return "—";
      let total = 0;
      for (let i=1; i<times.length; i++) total += times[i] - times[i-1];
      return duration(total / (times.length - 1));
    }

    function render() {
      const selected = range.value;
      const cutoff = selected === "all" ? 0 : Date.now() - Number(selected) * 86400000;
      const rows = historical.filter(x => new Date(x.time).getTime() >= cutoff);
      const groups = [
        {type:"3 Rolls", label:"3 Rolls", count:0},
        {type:"5 Rolls", label:"5 Rolls", count:0},
        {type:"Big Win", label:"Big Wins ≥100x", count:0}
      ];
      groups.forEach(g => {
        const found = rows.filter(x => x.type === g.type);
        g.count = found.length;
        g.gap = avgInterval(found);
      });
      cards.innerHTML = "";
      groups.forEach(g => {
        const card = document.createElement("div");
        card.style.cssText = "background:#10182a;padding:12px;border-radius:10px";
        const title = document.createElement("div");
        title.style.cssText = "color:#a9b6d0;font-size:13px";
        title.textContent = g.label;
        const count = document.createElement("b");
        count.style.cssText = "display:block;font-size:25px;margin:3px 0";
        count.textContent = String(g.count);
        const gap = document.createElement("span");
        gap.style.cssText = "color:#a9b6d0;font-size:12px";
        gap.textContent = "Average interval: " + g.gap;
        card.append(title, count, gap);
        cards.appendChild(card);
      });

      const buckets = Array(24).fill(0);
      rows.forEach(x => buckets[manilaHour(x.time)]++);
      const max = Math.max(...buckets);
      if (!max) {
        peak.textContent = "No qualifying records in this period.";
      } else {
        const best = buckets.map((n,h) => ({n,h})).filter(x => x.n === max)
          .map(x => String(x.h).padStart(2,"0") + ":00").join(", ");
        peak.textContent = best + " — " + max + " recorded event(s)";
      }
      hoursEl.replaceChildren();
      buckets.forEach((n,h) => {
        const line = document.createElement("div");
        line.textContent = String(h).padStart(2,"0") + ":00 — " + n;
        hoursEl.appendChild(line);
      });
      status.textContent = historical.length + " saved event(s) loaded · " + rows.length + " in selected period";
      renderV3(rows);
    }

    async function load() {
      try {
        const response = await fetch("/api/history?type=all&limit=1000", {cache:"no-store"});
        if (!response.ok) throw new Error("History API HTTP " + response.status);
        historical = normalize(await response.json());
        const currentIds = new Set(historical.map(x => x.id + "|" + x.type + "|" + x.time));
        if (!firstLoad && "Notification" in window && Notification.permission === "granted") {
          const added = historical.filter(x => !knownIds.has(x.id + "|" + x.type + "|" + x.time));
          added.slice(0,3).forEach(x => new Notification("Big Baller Tracker — New record", {
            body:`${x.type} recorded at ${new Date(x.time).toLocaleString("en-PH", {timeZone:"Asia/Manila"})}. Historical alert only.`,
            tag: "big-baller-" + x.id + "-" + x.type
          }));
        }
        knownIds = currentIds;
        firstLoad = false;
        render();
      } catch (error) {
        status.textContent = "History unavailable: " + error.message;
      }
    }
    range.addEventListener("change", render);
    load();
    setInterval(load, 76000);
  };

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init, {once:true});
  } else {
    init();
  }
})();
