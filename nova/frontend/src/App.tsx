import { Navigate, Route, Routes } from 'react-router-dom'
import RequireAdmin from './components/RequireAdmin'
import Shell from './components/Shell'
import Overview from './routes/Overview'
import Agent from './routes/Agent'
import AgentJobs from './routes/AgentJobs'
import Catalog from './routes/Catalog'
import DataProducts from './routes/DataProducts'
import Evals from './routes/Evals'
import Query from './routes/Query'
import Data from './routes/Data'
import Volumes from './routes/Volumes'
import Shares from './routes/Shares'
import VolumeFiles from './routes/VolumeFiles'
import Connections from './routes/Connections'
import Destinations from './routes/Destinations'
import Pipelines from './routes/Pipelines'
import Proposals from './routes/Proposals'
import Runs from './routes/Runs'
import PipelineDetail from './routes/PipelineDetail'
import RunDetail from './routes/RunDetail'
import RunNotebook from './routes/RunNotebook'
import Report from './routes/Report'
import Streams from './routes/Streams'
import StreamDetail from './routes/StreamDetail'
import Compute from './routes/Compute'
import Deployments from './routes/Deployments'
import DeploymentDetail from './routes/DeploymentDetail'
import QueryLog from './routes/QueryLog'
import Accelerations from './routes/Accelerations'
import AppDetail from './routes/AppDetail'
import AdminCatalogs from './routes/AdminCatalogs'
import AgentCalls from './routes/AgentCalls'
import AdminAgentTools from './routes/AdminAgentTools'
import Models from './routes/Models'
import Lineage from './routes/Lineage'
import Platform from './routes/Platform'
import Dashboards from './routes/Dashboards'
import Notebooks from './routes/Notebooks'
import NotebookDetail from './routes/NotebookDetail'
import Settings from './routes/Settings'
import Preferences from './routes/Preferences'
import Profile from './routes/Profile'
import NotFound from './routes/NotFound'

export default function App() {
  return (
    <Routes>
      <Route element={<Shell />}>
        <Route path="/"           element={<Overview   />} />
        <Route path="/catalog"    element={<Catalog    />} />
        <Route path="/volumes" element={<Volumes />} />
        <Route path="/volumes/:name" element={<VolumeFiles />} />
        <Route path="/shares" element={<Shares />} />
        <Route path="/agent"      element={<Agent      />} />
        <Route path="/agent/jobs" element={<AgentJobs  />} />
        <Route path="/products"    element={<DataProducts />} />
        <Route path="/evals"       element={<Evals       />} />
        <Route path="/query"      element={<Query      />} />
        <Route path="/data"       element={<Data       />} />
        <Route path="/connections" element={<Connections />} />
        <Route path="/destinations" element={<Destinations />} />
        <Route path="/jobs"       element={<Navigate to="/queries" replace />} />
        <Route path="/pipelines"  element={<Pipelines  />} />
        <Route path="/pipelines/:namespace/:name" element={<PipelineDetail />} />
        <Route path="/pipelines/:namespace/:name/runs/:runId" element={<RunDetail />} />
        <Route path="/pipelines/:namespace/:name/runs/:runId/notebook/:taskId" element={<RunNotebook />} />
        <Route path="/reports/:namespace/:name" element={<Report />} />
        <Route path="/runs" element={<Runs />} />
        <Route path="/proposals" element={<Proposals />} />
        <Route path="/streams" element={<Streams />} />
        <Route path="/streams/:namespace/:name" element={<StreamDetail />} />
        <Route path="/compute" element={<Compute />} />
        <Route path="/deployments" element={<Deployments />} />
        <Route path="/deployments/:id" element={<DeploymentDetail />} />
        <Route path="/queries"    element={<QueryLog   />} />
        <Route path="/accelerations" element={<Accelerations />} />
        <Route path="/apps"       element={<Navigate to="/platform" replace />} />
        <Route path="/apps/:id"   element={<RequireAdmin><AppDetail /></RequireAdmin>} />
        <Route path="/platform"   element={<RequireAdmin><Platform  /></RequireAdmin>} />
        <Route path="/admin/catalogs" element={<RequireAdmin><AdminCatalogs /></RequireAdmin>} />
        <Route path="/admin/agent-calls" element={<RequireAdmin><AgentCalls /></RequireAdmin>} />
        <Route path="/admin/agent-tools" element={<RequireAdmin><AdminAgentTools /></RequireAdmin>} />
        <Route path="/admin/models" element={<RequireAdmin><Models /></RequireAdmin>} />
        <Route path="/lineage"    element={<Lineage    />} />
        <Route path="/dashboards" element={<Dashboards />} />
        <Route path="/notebooks"  element={<Notebooks  />} />
        <Route path="/notebooks/:group/:name" element={<NotebookDetail />} />
        <Route path="/health"     element={<Navigate to="/platform" replace />} />
        <Route path="/settings"   element={<RequireAdmin><Settings  /></RequireAdmin>} />
        <Route path="/preferences" element={<Preferences />} />
        <Route path="/profile"   element={<Profile />} />
        {/* Last, so an unknown path renders the shell with a message instead of nothing. */}
        <Route path="*"           element={<NotFound   />} />
      </Route>
    </Routes>
  )
}
