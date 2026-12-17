import { TestBed } from '@angular/core/testing';

import { GlobalLoaderService } from './global-loader.service';

describe('GlobalLoaderService', () => {
  let service: GlobalLoaderService;

  beforeEach(() => {
    service = TestBed.inject(GlobalLoaderService);
  });

  it('should be inactive by default', () => {
    expect(service.message()).toBeNull();
  });

  it('should set and clear the message', () => {
    service.start('Reconnecting, please wait ...');
    expect(service.message()).toBe('Reconnecting, please wait ...');
    service.stop();
    expect(service.message()).toBeNull();
  });
});
