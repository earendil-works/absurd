import { Empty } from "@/components/Feedback";
import { RouterButtonLink } from "@/components/RouterLink";

export default function NotFound() {
  return (
    <div className="page">
      <h1 className="visually-hidden" tabIndex={-1}>
        Page not found
      </h1>
      <Empty
        title="This page does not exist"
        actions={<RouterButtonLink to="/">Go to the overview</RouterButtonLink>}
      />
    </div>
  );
}
