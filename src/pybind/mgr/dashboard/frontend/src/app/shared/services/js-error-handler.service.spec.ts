import { Injector } from '@angular/core';
import { Router } from '@angular/router';
import { throwError } from 'rxjs';

import { DashboardError } from '~/app/core/error/error';
import { LoggingService } from '../api/logging.service';
import { JsErrorHandler } from './js-error-handler.service';

describe('JsErrorHandler', () => {
  let handler: JsErrorHandler;
  let loggingService: { jsError: jest.Mock };
  let router: { navigate: jest.Mock };

  beforeEach(() => {
    loggingService = { jsError: jest.fn() };
    router = { navigate: jest.fn() };
    const injector = {
      get: (token: unknown) => (token === LoggingService ? loggingService : null)
    } as unknown as Injector;
    handler = new JsErrorHandler(injector, router as unknown as Router);
  });

  it('should report the error and rethrow it', () => {
    loggingService.jsError.mockReturnValue(throwError(() => new Error('fail')));
    const error = new Error('boom');
    expect(() => handler.handleError(error)).toThrow(error);
    expect(loggingService.jsError).toHaveBeenCalledWith(window.location.href, 'boom', error.stack);
  });

  it('should not rethrow when the logging request fails', () => {
    loggingService.jsError.mockReturnValue(throwError(() => ({ status: 401 })));
    const error = { rejection: new DashboardError('x'), message: 'm', stack: 's' };
    expect(() => handler.handleError(error)).not.toThrow();
  });
});
