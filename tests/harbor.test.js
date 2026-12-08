const http = require("http");
const { createHmac, timingSafeEqual } = require("crypto");

const SECRET = process.env.HARBOR_SIGNING_SECRET || "harbor-dev-secret";
const processedJobs = new Set(); // In-memory idempotency store for testing

http.createServer((req, res) => {
    let rawBody = "";
    req.on("data", (chunk) => (rawBody += chunk));
    req.on("end", () => {
        const jobId = req.headers["x-harbor-job-id"];
        const attempt = req.headers["x-harbor-attempt"];
        const timestamp = req.headers["x-harbor-timestamp"];
        const incomingSig = req.headers["x-harbor-signature"] || "";

        // 1. Reject replays older than 5 minutes
        if (!timestamp || Math.abs(Date.now() - Number(timestamp)) > 5 * 60 * 1000) {
            res.writeHead(401).end("Expired or missing timestamp");
            return;
        }

        // 2. Recompute expected signature and compare in constant time
        const expectedSig =
            "sha256=" +
            createHmac("sha256", SECRET).update(`${timestamp}.${rawBody}`).digest("hex");

        const valid =
            incomingSig.length === expectedSig.length &&
            timingSafeEqual(Buffer.from(incomingSig), Buffer.from(expectedSig));

        if (!valid) {
            console.log(`[REJECTED] Invalid signature for job ${jobId}`);
            res.writeHead(401).end("Invalid signature");
            return;
        }

        // 3. Receiver-side idempotency check
        if (processedJobs.has(jobId)) {
            console.log(`[DUPLICATE] Already processed job ${jobId} (attempt ${attempt})`);
            res.writeHead(200).end("Already processed");
            return;
        }

        processedJobs.add(jobId);
        console.log(`[VERIFIED] Job ${jobId} | Attempt ${attempt} | Body: ${rawBody}`);
        res.writeHead(200).end("OK");
    });
}).listen(4000, () => console.log("Test webhook receiver listening on http://localhost:4000"));