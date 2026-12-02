const fs = require("node:fs");
const handlers = require("../../src/handlers");

handlers["send-email"] = async () => {
    fs.writeSync(1, "CRASH_TEST_HANDLER_ENTERED\n");
    process.exit(73);
};
