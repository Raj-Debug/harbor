async function sendEmail(data) {
    console.log(`Started: ${data.to} at ${Date.now()}`);

    await new Promise(resolve => setTimeout(resolve, 5000));

    console.log(`Finished: ${data.to} at ${Date.now()}`);
}

module.exports = sendEmail;