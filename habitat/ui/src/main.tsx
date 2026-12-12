import "@earendil-works/elanor-fonts/niphra-serif.css";
import "@earendil-works/elanor-fonts/niphra-mono.css";
import "@earendil-works/design-tokens/earendil.css";
import "@earendil-works/elanor-react/elanor.min.css";
import "./app.css";

import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { BrowserRouter } from "react-router";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { Tooltip } from "@earendil-works/elanor-react";

import App from "./App";
import { APIError } from "@/lib/api";
import { getRuntimeConfig } from "@/lib/runtime";
import { applyColorScheme } from "@/lib/hooks";

applyColorScheme();

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      // Data is refreshed by the live interval and on navigation; refetching
      // whenever the window regains focus only adds load to the database.
      refetchOnWindowFocus: false,
      staleTime: 2_000,
      retry: (failureCount, error) =>
        !(error instanceof APIError && error.status < 500) && failureCount < 2,
    },
  },
});

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <BrowserRouter basename={getRuntimeConfig().basePath || "/"}>
        <Tooltip.Provider>
          <App />
        </Tooltip.Provider>
      </BrowserRouter>
    </QueryClientProvider>
  </StrictMode>,
);
