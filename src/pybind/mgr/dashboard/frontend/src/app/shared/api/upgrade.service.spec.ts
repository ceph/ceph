import { UpgradeService } from './upgrade.service';
import { configureTestBed } from '~/testing/unit-test-helper';
import { HttpClientTestingModule, HttpTestingController } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { SummaryService } from '../services/summary.service';
import { BehaviorSubject } from 'rxjs';
import { ModalModule } from 'carbon-components-angular';
import { VERSION_PREFIX } from '~/app/shared/constants/app.constants';

export class SummaryServiceMock {
  summaryDataSource = new BehaviorSubject({
    version:
      `${VERSION_PREFIX} 18.1.3-12222-gcd0cd7cb ` +
      '(b8193bb4cda16ccc5b028c3e1df62bc72350a15d) reef (dev)'
  });
  summaryData$ = this.summaryDataSource.asObservable();

  subscribe(call: any) {
    return this.summaryData$.subscribe(call);
  }
}

describe('UpgradeService', () => {
  let service: UpgradeService;
  let httpTesting: HttpTestingController;

  configureTestBed({
    imports: [HttpClientTestingModule, ModalModule],
    providers: [UpgradeService, { provide: SummaryService, useClass: SummaryServiceMock }]
  });

  beforeEach(() => {
    service = TestBed.inject(UpgradeService);
    httpTesting = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    httpTesting.verify();
  });

  it('should be created', () => {
    expect(service).toBeTruthy();
  });

  it('should call upgrade list', () => {
    service.list().subscribe();
    const req = httpTesting.expectOne('api/cluster/upgrade');
    expect(req.request.method).toBe('GET');
  });

  it('should not show any version if the registry versions are older than the cluster version', () => {
    const upgradeInfoPayload = {
      image: 'quay.io/ceph-test/ceph',
      registry: 'quay.io',
      versions: ['18.1.0', '18.1.1', '18.1.2']
    };
    const expectedVersions: string[] = [];
    expect(service.versionAvailableForUpgrades(upgradeInfoPayload).versions).toEqual(
      expectedVersions
    );
  });

  describe('versionAvailableForUpgrades', () => {
    const upgradableVersions = (current: string, versions: string[]) => {
      const summaryService = TestBed.inject(SummaryService) as unknown as SummaryServiceMock;
      summaryService.summaryDataSource.next({ version: `${VERSION_PREFIX} ${current}` });
      return service.versionAvailableForUpgrades({
        image: 'quay.io/ceph/ceph',
        registry: 'quay.io',
        versions
      }).versions;
    };
    const stable = '21.2.1 (b8193bb4cda16ccc5b028c3e1df62bc72350a15d) umbrella (stable)';

    it('should offer newer versions of the same major release', () => {
      expect(upgradableVersions(stable, ['21.2.0', '21.2.1', '21.2.2', '22.2.0'])).toEqual([
        '21.2.2'
      ]);
    });

    it('should offer newer versions on a development build', () => {
      expect(
        upgradableVersions('21.2.1-12-gcd0cd7cb (b8193bb4) umbrella (dev)', ['21.2.2'])
      ).toEqual(['21.2.2']);
    });

    it('should compare and sort versions numerically', () => {
      expect(upgradableVersions(stable, ['21.2.10', '21.2.9', '21.2.2'])).toEqual([
        '21.2.2',
        '21.2.9',
        '21.2.10'
      ]);
      expect(
        upgradableVersions('21.2.9 (b8193bb4) umbrella (stable)', ['21.2.8', '21.2.10'])
      ).toEqual(['21.2.10']);
    });

    it('should not offer an older minor version with a higher patch number', () => {
      expect(upgradableVersions(stable, ['21.1.5'])).toEqual([]);
    });
  });

  it('should start the upgrade', () => {
    service.start('18.1.0').subscribe();
    const req = httpTesting.expectOne('api/cluster/upgrade/start');
    expect(req.request.method).toBe('POST');
    expect(req.request.body).toEqual({ version: '18.1.0' });
  });
});
