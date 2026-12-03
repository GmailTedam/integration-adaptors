import './styles/design-system.css';
import { Cin2Wave8GlobalWaWorkstation } from './Cin2Wave8GlobalWaWorkstation';
import { installHciSe001PolicyDenialInterceptor } from './utils/hciSe001PolicyDenial';
installHciSe001PolicyDenialInterceptor();
export { Cin2Wave8GlobalWaWorkstation };

import { initTelemetry as _initTelemetry, logError as _logObsError } from './lib/observability';
_initTelemetry({ app: 'integration-adaptors' });
if (typeof window !== 'undefined') {
  window.addEventListener('error', (e) => _logObsError(e.error || e.message));
  window.addEventListener('unhandledrejection', (e) => _logObsError(e.reason));
}
