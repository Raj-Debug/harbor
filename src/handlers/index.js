const sendEmail = require("./sendEmail");
const failTest = require("./failTest");
const crashTest = require("./crashTest");


const handlers = {
    "send-email": sendEmail,
    "fail-test": failTest,
    "crash-test": crashTest
};

module.exports = handlers;