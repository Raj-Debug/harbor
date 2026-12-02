const express = require("express");
const router = express.Router();

const { createProject } = require("../services/project");

router.post("/", async (req, res) => {
    try {
        const { name } = req.body;

        if (!name || typeof name !== "string") {
            return res.status(400).json({
                error: "Project name is required"
            });
        }

        const project = await createProject(name);

        res.status(201).json({
            message: "Project created successfully",
            project
        });

    } catch (error) {
        console.error("Project creation failed:", error);

        res.status(500).json({
            error: "Failed to create project"
        });
    }
});

module.exports = router;