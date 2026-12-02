const express = require("express");

const app = express();

app.use(express.json());

const jobRoutes = require("./routes/jobRoutes");

const projectRoutes = require("./routes/projectRoutes");

app.use("/jobs", jobRoutes);

app.use("/projects", projectRoutes);

app.get("/health", (req, res) => {
    res.status(200).json({
        status: "ok",
        service: "Harbor"
    });
});

module.exports = app;