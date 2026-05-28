import React, { useEffect, useState } from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import ChartPage from "./components/ChartPage";
import "./index.css";

function Router() {
  const [page, setPage] = useState(() => window.location.hash.replace("#", ""));

  useEffect(() => {
    const onHashChange = () => setPage(window.location.hash.replace("#", ""));
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);

  if (page === "chart" || page === "chart1" || page === "chart2") {
    return <ChartPage />;
  }

  return <App />;
}

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <Router />
  </React.StrictMode>
);
