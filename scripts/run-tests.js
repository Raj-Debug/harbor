const { spawn, spawnSync } = require("node:child_process");
const { randomUUID } = require("node:crypto");
const path = require("node:path");

const root = path.resolve(__dirname, "..");
const containerName = `harbor-test-redis-${process.pid}-${randomUUID().slice(0, 8)}`;
let testProcess;

function runDocker(args, options = {}) {
    return spawnSync("docker", args, {
        cwd: root,
        encoding: "utf8",
        windowsHide: true,
        ...options
    });
}

function assertDockerSucceeded(result, action) {
    if (result.error || result.status !== 0) {
        throw new Error(
            `Docker ${action} failed: ${result.error?.message || result.stderr || result.stdout}`
        );
    }
}

function waitForProcess(child) {
    return new Promise((resolve, reject) => {
        child.once("error", reject);
        child.once("exit", (code, signal) => resolve({ code, signal }));
    });
}

async function waitForRedis(containerName) {
    for (let attempt = 0; attempt < 40; attempt += 1) {
        const result = runDocker(["exec", containerName, "redis-cli", "ping"]);

        if (result.status === 0 && result.stdout.trim() === "PONG") {
            return;
        }

        await new Promise(resolve => setTimeout(resolve, 250));
    }

    throw new Error("The isolated test Redis container did not become ready.");
}

async function main() {
    const started = runDocker([
        "run",
        "--rm",
        "--detach",
        "--name",
        containerName,
        "--publish",
        "127.0.0.1::6379",
        "redis:7-alpine"
    ]);
    assertDockerSucceeded(started, "test Redis startup");

    const portResult = runDocker(["port", containerName, "6379/tcp"]);
    assertDockerSucceeded(portResult, "test Redis port lookup");

    const match = portResult.stdout.trim().match(/:(\d+)\s*$/);
    if (!match) {
        throw new Error(`Could not read the isolated Redis port: ${portResult.stdout.trim()}`);
    }

    const redisUrl = `redis://127.0.0.1:${match[1]}`;
    await waitForRedis(containerName);

    const vitestPath = path.join(root, "node_modules", "vitest", "vitest.mjs");
    testProcess = spawn(
        process.execPath,
        [vitestPath, "run", "--maxWorkers=1", "--testTimeout=60000", "--hookTimeout=15000"],
        {
            cwd: root,
            env: {
                ...process.env,
                REDIS_URL: redisUrl,
                HARBOR_TEST_REDIS_URL: redisUrl,
                HARBOR_TEST_REDIS_GUARD: containerName
            },
            stdio: "inherit",
            windowsHide: true
        }
    );

    const result = await waitForProcess(testProcess);
    testProcess = null;

    if (result.code !== 0) {
        process.exitCode = result.code || 1;
    }
}

async function cleanup() {
    if (testProcess && testProcess.exitCode === null) {
        testProcess.kill();
        await new Promise(resolve => testProcess.once("exit", resolve));
    }

    // This name is generated for this invocation and cannot match Harbor's dev Redis container.
    const stopped = runDocker(["stop", containerName]);
    if (stopped.status !== 0) {
        runDocker(["rm", "--force", containerName]);
    }
}

main()
    .catch(error => {
        console.error(error.message);
        process.exitCode = 1;
    })
    .finally(cleanup);

process.once("SIGINT", () => {
    if (testProcess && testProcess.exitCode === null) {
        testProcess.kill();
    }
});
