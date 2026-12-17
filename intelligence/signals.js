    // Runs in the comparison renderer so filters and request identity stay in sync.
    if (data.sentiment) {
      const pct = n => format(n, percent);
      const summary = data.sentiment;
      const labels = ["positive", "neutral", "negative"];
      const colors = ["#65e8c8", "#91aaff", "#ff9d9d"];
      let panel = node("signals");
      if (!panel) {
        panel = el("article");
        panel.id = "signals";
        panel.className = "card full";
        node("comparison").closest("article").after(panel);
      }
      const open = panel.querySelector?.("details")?.open;
      panel.replaceChildren(el("h2", "Sentiment in monitored conversations"),
        el("p", "Whole-post tone for single matches only. Multiple matches in the revision are unavailable for attribution."));
      const metrics = el("div");
      metrics.style.cssText = "display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:10px";
      for (const [title, value] of [["Net sentiment", pct(summary.net)], ["Classified", format(summary.classified)],
        ["Coverage", pct(summary.coverage)], ["Unavailable", format(summary.unavailable)]]) {
        const card = el("div");
        card.className = "card metric";
        const stat = el("p", value);
        stat.className = "value";
        stat.style.fontSize = "1.65rem";
        card.append(el("h3", title), stat);
        metrics.append(card);
      }
      panel.append(metrics);
      const breakdown = (s, key) => format(s.counts[key]) + " (" + pct(s.shares[key]) + ")";
      if (summary.classified) {
        const bar = el("div"), legend = el("p");
        bar.style.cssText = "display:flex;height:16px;border-radius:6px;overflow:hidden;margin-top:18px";
        labels.forEach((label, i) => {
          const piece = el("span"), text = el("span", label + " " + breakdown(summary, label) + "   ");
          piece.style.width = (summary.shares[label] * 100) + "%";
          piece.style.background = text.style.color = colors[i];
          bar.append(piece);
          legend.append(text);
        });
        panel.append(bar, legend);
      } else panel.append(el("p", data.total_mentions ? "No attributable classifications yet. Check language, retention and worker availability." : "No matching conversations."));
      if (!data.coverage.exact_authors_available || data.coverage.source_status === "incomplete")
        panel.append(el("p", "Partial history. Percentages describe classified observations only."));
      const tableFor = (parent, headings) => {
        const wrap = el("div"), table = el("table");
        wrap.className = "table-scroll";
        wrap.style.maxHeight = "340px";
        rows(table, headings, true);
        wrap.append(table);
        parent.append(wrap);
        return table;
      };
      const comparison = tableFor(panel, ["Entity", "Positive", "Neutral", "Negative", "Unavailable", "Coverage", "Net", "Previous net", "Change (pp)"]);
      for (const e of data.entities) {
        const s = e.sentiment;
        rows(comparison, [names[e.key], ...labels.map(k => breakdown(s, k)), format(s.unavailable), pct(s.coverage),
          pct(s.net), pct(e.previous_sentiment.net), e.net_change == null ? "Insufficient data" : (100 * e.net_change).toFixed(1)]);
      }
      const history = el("details");
      history.open = Boolean(open);
      history.append(el("summary", "Sentiment trends by entity · local time"));
      history.append(el("p", "Net by bucket, oldest first. Teal rises above zero, pink falls below. Gaps indicate insufficient data."));
      for (const entity of data.entities) {
        const line = el("div");
        line.style.cssText = "display:flex;height:54px;gap:1px;background:linear-gradient(transparent 49%,#708398 49% 51%,transparent 51%);margin:6px 0 14px";
        for (const point of data.trend) {
          const s = point.sentiment[entity.key];
          const valid = point.coverage.exact_authors_available && point.coverage.source_status !== "incomplete" && s.coverage >= .8;
          const slot = el("span");
          slot.style.cssText = "position:relative;flex:1";
          slot.title = new Date(point.start).toLocaleString() + " · " + (valid ? pct(s.net) : "Insufficient data");
          if (valid) {
            const bar = el("span");
            bar.style.cssText = "position:absolute;width:100%;min-height:2px";
            bar.style.height = (Math.abs(s.net) * 50) + "%";
            bar.style.top = (50 - Math.max(0, s.net) * 50) + "%";
            bar.style.background = s.net > 0 ? colors[0] : s.net < 0 ? colors[2] : colors[1];
            slot.append(bar);
          }
          line.append(slot);
        }
        history.append(el("strong", names[entity.key]), line);
      }
      const series = tableFor(history, ["Bucket", "Entity", "Positive", "Neutral", "Negative", "Net", "Coverage", "History"]);
      for (const point of data.trend) {
        for (const [key, s] of Object.entries(point.sentiment)) {
          rows(series, [new Date(point.start).toLocaleString(), names[key], ...labels.map(k => pct(s.shares[k])),
            pct(s.net), pct(s.coverage), point.coverage.exact_authors_available ? point.coverage.source_status : "Evidence expired"]);
        }
      }
      panel.append(history, el("h3", "Unusual activity"));
      panel.style.overflowWrap = "anywhere";
      const feed = el("ol", "Checking completed hours…");
      panel.append(feed);
      const id = requestId;
      request("/watchlists/" + detail.id + "/anomalies", "POST", {
        revision_id: data.revision_id, start: data.start, end: data.end, entities: data.entities.map(e => e.key),
      }).then(items => {
        if (id !== requestId) return;
        feed.replaceChildren();
        if (!items.length) feed.append(el("li", "No recorded deviations. Detection requires a running worker and sufficient complete hours."));
        for (const item of items) {
          const value = item.kind === "negative_spike" || item.kind === "net_shift" ? pct : format;
          const li = el("li", names[item.entity_key] + " · " + item.kind.replaceAll("_", " ") + " · " +
            new Date(item.hour_start).toLocaleString() + " · " + value(item.observed) + " vs median " +
            value(item.baseline) + " · severity " + item.severity.toFixed(1) + " ");
          item.evidence.forEach((href, i) => {
            if (!/^https:\/\/bsky\.app\/profile\/[^/]+\/post\/[^/]+$/.test(href)) return;
            const link = el("a", "Source " + (i + 1) + " ");
            link.href = href;
            link.target = "_blank";
            link.rel = "noopener noreferrer";
            li.append(link);
          });
          feed.append(li);
        }
      }).catch(() => { if (id === requestId) feed.textContent = "Could not load anomalies. Retry Compare."; });
      data.posts.forEach((post, i) => node("evidence").children[i]?.append(
        el("small", " · Post tone: " + (post.sentiment && post.sentiment !== "unavailable" ?
          post.sentiment : "unavailable (" + (post.inference_status || "pending") + ")"))));
    }
