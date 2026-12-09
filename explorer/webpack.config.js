const path = require("path");

module.exports = {
  entry: "./src/main.js",
  output: {
    filename: "main.js",
    path: path.resolve(__dirname, "dist"),
    publicPath: "auto",
  },
  experiments: { asyncWebAssembly: true },
  performance: { hints: false },
  resolve: {
    // file: dependencies are symlinks; resolve lumina-node-wasm from our node_modules.
    modules: [path.resolve(__dirname, "node_modules")],
  },
};
