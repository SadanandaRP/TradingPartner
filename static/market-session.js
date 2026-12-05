(() => {
  const $ = (selector) => document.querySelector(selector);
  const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (char) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  }[char]));

  const style = document.createElement("style");
  style.textContent = ".market-summary{grid-template-columns:repeat(4,minmax(0,1fr))}.market-session-card{padding:11px 12px;background:#0b1520;border:1px solid #223246;border-radius:5px;min-width:0}.market-session-card span,.market-session-card small{display:block;color:#8798ad;font-size:9px}.market-session-card b{display:block;margin:6px 0 4px;color:#e7eef7;font:600 12px var(--mono)}@media(max-width:900px){.market-summary{grid-template-columns:repeat(2,minmax(0,1fr))}}@media(max-width:600px){.market-summary{grid-template-columns:1fr}}";
  document.head.appendChild(style);

  function ensureSessionCard() {
    const summary = $(".market-summary");
    if (!summary || $("#market-session-status")) return;
    const card = document.createElement("div");
    card.className = "market-session-card";
    card.innerHTML = '<span>NSE cash session</span><b id="market-session-status">CHECKING</b><small id="market-session-detail">Checking exchange calendar and IST clock</small>';
    summary.appendChild(card);
  }

  async function refreshMarketIntelligence() {
    ensureSessionCard();
    try {
      const response = await fetch("/api/market/intelligence", { cache: "no-store" });
      if (!response.ok) throw new Error("Market-intelligence endpoint returned " + response.status);
      const data = await response.json();
      const session = data.market_session || {};
      const regime = data.regime || {};
      const status = $("#market-session-status");
      const detail = $("#market-session-detail");
      if (status) status.textContent = session.label || session.status || "UNKNOWN";
      if (detail) detail.textContent = (session.reason || "Session status unavailable") + (session.status === "CALENDAR_UNVERIFIED" ? " · NSE holiday calendar must be configured" : (session.calendar_verified ? " · NSE calendar verified" : ""));

      const regimeEl = $("#regime");
      const reasonEl = $("#regime-reason");
      if (regimeEl) {
        const historical = regime.is_current === false && regime.regime && regime.regime !== "UNKNOWN";
        regimeEl.textContent = historical ? "LAST SESSION · " + regime.regime : (regime.regime || "UNKNOWN");
      }
      if (reasonEl) {
        const parts = [regime.reason || regime.detail || "Regime evidence unavailable"];
        if (regime.as_of) parts.push("As of " + new Date(regime.as_of).toLocaleString("en-IN", { timeZone: "Asia/Kolkata" }) + " IST");
        if (regime.breadth) parts.push("Breadth " + regime.breadth.advancers + " up / " + regime.breadth.decliners + " down");
        if (regime.vix_source) parts.push("India VIX: " + regime.vix_source);
        reasonEl.textContent = parts.join(" · ");
      }

      const quality = $("#market-quality");
      const qualityDetail = quality?.parentElement?.querySelector("small");
      if (quality && ["CLOSED_WEEKEND", "CLOSED_PRE_SESSION", "CLOSED_POST_SESSION"].includes(session.status)) {
        quality.textContent = "MARKET CLOSED";
        quality.className = "amber-text";
        if (qualityDetail) qualityDetail.textContent = (session.reason || "NSE cash market is closed") + " · quotes remain non-entry-quality; stale timestamps and missing fields are still shown below.";
      } else if (quality && session.status === "PRE_OPEN") {
        quality.textContent = "PRE-OPEN";
        quality.className = "amber-text";
        if (qualityDetail) qualityDetail.textContent = "Pre-open session · strategy entries remain disabled until the regular session and strategy entry window."; 
      } else if (quality && session.status === "CLOSED_EXCHANGE_HOLIDAY") {
        quality.textContent = "NSE HOLIDAY";
        quality.className = "amber-text";
        if (qualityDetail) qualityDetail.textContent = "Exchange holiday · no new entries; quote freshness is not assumed.";
      } else if (quality && session.status === "CALENDAR_UNVERIFIED") {
        quality.textContent = "CALENDAR UNVERIFIED";
        quality.className = "negative";
        if (qualityDetail) qualityDetail.textContent = "Entries remain blocked until the current official NSE holiday calendar is configured.";
      } else if (quality && session.status === "OPEN") {
        const counts = regime.breadth;
        if (qualityDetail && counts) qualityDetail.textContent = "NSE open · breadth " + counts.advancers + " up / " + counts.decliners + " down · " + (regime.is_current ? "live completed candles" : "historical regime only");
      }
    } catch (error) {
      const status = $("#market-session-status");
      const detail = $("#market-session-detail");
      if (status) status.textContent = "STATUS UNAVAILABLE";
      if (detail) detail.textContent = error.message;
    }
  }

  document.addEventListener("DOMContentLoaded", () => {
    ensureSessionCard();
    refreshMarketIntelligence();
    setInterval(refreshMarketIntelligence, 60000);
    $("#fyers-refresh")?.addEventListener("click", () => setTimeout(refreshMarketIntelligence, 1500));
  });
})();
