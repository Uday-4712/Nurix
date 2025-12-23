const makeLog =
  (level) =>
  (message, meta = {}) => {
    const entry = {
      level,
      message,
      time: new Date().toISOString(),
      ...meta,
    };
    console.log(JSON.stringify(entry));
  };

module.exports = {
  info: makeLog("info"),
  warn: makeLog("warn"),
  error: makeLog("error"),
};
