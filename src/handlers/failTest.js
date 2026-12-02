async function failTest(data) {
    console.log("Executing failure test...");
    throw new Error("Intentional failure for Harbor testing");
}

module.exports = failTest;