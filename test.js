const axios = require("axios");

async function testAPI() {
  try {
    const res = await axios.get("https://api.twelvedata.com/price", {
      params: {
        symbol: "AAPL",
        apikey: "2d7e365dbf814ccaabd98f94685d4049"
      }
    });

    console.log("Response:", res.data);
  } catch (err) {
    console.log("Error:", err.message);
  }
}

testAPI();