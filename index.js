const snap7 = require('node-snap7');

const client = new snap7.S7Client();

const plcIP = '10.10.212.130';

client.ConnectTo(plcIP, 0, 1, function(err) {
  if (err) {
    console.log("Connection failed. Error:", client.ErrorText(err));
    return;
  }

  client.GetPlcDateTime(function(err, date) {
    if (err) {
      console.log("Failed to get PLC time:", client.ErrorText(err));
    } else {
      console.log("PLC System DateTime:", date.toISOString());
    }

    client.Disconnect();
  });
});
