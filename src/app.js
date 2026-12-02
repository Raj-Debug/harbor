const express = require("express");

const app = express();

app.use(express.json());

const jobRoutes = require("./routes/jobRoutes");

app.use("/jobs", jobRoutes);

app.get("/health", (req, res) => {
    res.status(200).json({
        status: "ok",
        service: "Harbor"
    });
});

module.exports = app;