const express = require("express");
const app = express();
app.use(express.json());

app.post("/ok", (req, res) => {
    console.log("[/ok] received:", req.body);
    res.status(200).json({ received: true });
});

app.post("/fail", (req, res) => {
    console.log("[/fail] received:", req.body);
    res.status(500).json({ error: "Simulated server crash" });
});

app.post("/slow", async (req, res) => {
    console.log("[/slow] received, sleeping 10s...");
    await new Promise((r) => setTimeout(r, 10000));
    res.status(200).json({ received: true });
});

app.listen(4000, () => console.log("Mock receiver running on http://localhost:4000"));
