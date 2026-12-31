import { ComponentFixture, TestBed, fakeAsync, tick } from '@angular/core/testing';
import { HttpClientTestingModule } from '@angular/common/http/testing';
import { RouterTestingModule } from '@angular/router/testing';
import { ActivatedRoute, Router } from '@angular/router';
import { Subject, of } from 'rxjs';

import { NvmeofSubsystemNamespacesListComponent } from './nvmeof-subsystem-namespaces-list.component';
import { NvmeofService } from '~/app/shared/api/nvmeof.service';
import { NvmeofStateService } from '../nvmeof-state.service';
import { SharedModule } from '~/app/shared/shared.module';
import { AuthStorageService } from '~/app/shared/services/auth-storage.service';

describe('NvmeofSubsystemNamespacesListComponent', () => {
  let component: NvmeofSubsystemNamespacesListComponent;
  let fixture: ComponentFixture<NvmeofSubsystemNamespacesListComponent>;
  let nvmeofService: NvmeofService;

  const mockNamespaces = [
    {
      nsid: 1,
      subsystem_nqn: 'nqn.2016-06.io.spdk:cnode1',
      rbd_image_name: 'image1',
      rbd_pool_name: 'pool1',
      rbd_image_size: 1024,
      block_size: 512,
      rw_ios_per_second: 100
    },
    {
      nsid: 2,
      subsystem_nqn: 'nqn.2016-06.io.spdk:cnode2', // Different subsystem
      rbd_image_name: 'image2',
      rbd_pool_name: 'pool1',
      rbd_image_size: 1024,
      block_size: 512,
      rw_ios_per_second: 100
    }
  ];

  class MockAuthStorageService {
    getPermissions() {
      return { nvmeof: {} };
    }
  }

  beforeEach(async () => {
    const refresh$ = new Subject<void>();
    await TestBed.configureTestingModule({
      declarations: [NvmeofSubsystemNamespacesListComponent],
      imports: [HttpClientTestingModule, RouterTestingModule, SharedModule],
      providers: [
        {
          provide: ActivatedRoute,
          useValue: {
            parent: {
              params: of({ subsystem_nqn: 'nqn.2016-06.io.spdk:cnode1', group: 'group1' })
            },
            queryParams: of({ group: 'group1' })
          }
        },
        {
          provide: NvmeofService,
          useValue: {
            listNamespaces: jest.fn().mockReturnValue(of(mockNamespaces))
          }
        },
        { provide: AuthStorageService, useClass: MockAuthStorageService },
        {
          provide: NvmeofStateService,
          useValue: { refresh$: refresh$.asObservable(), requestRefresh: jest.fn() }
        }
      ]
    }).compileComponents();
  });

  beforeEach(() => {
    fixture = TestBed.createComponent(NvmeofSubsystemNamespacesListComponent);
    component = fixture.componentInstance;
    nvmeofService = TestBed.inject(NvmeofService);
    fixture.detectChanges();
  });

  it('should create', () => {
    expect(component).not.toBeNull();
    expect(component).not.toBeUndefined();
  });

  it('should list namespaces filtered by subsystem', fakeAsync(() => {
    component.ngOnInit(); // Trigger ngOnInit
    tick(); // wait for ngOnInit subscription
    expect(nvmeofService.listNamespaces).toHaveBeenCalledWith(
      'group1',
      'nqn.2016-06.io.spdk:cnode1'
    );
    expect(component.namespaces.length).toEqual(2);
    expect(component.namespaces[0].nsid).toEqual(1);
  }));
  it('should have table actions defined', () => {
    component.ngOnInit();
    expect(component.tableActions).toBeDefined();
    expect(component.tableActions.length).toBeGreaterThan(0);
  });
  describe('Subsystem namespace resource navigation', () => {
    function renderCell(
      field: 'pool' | 'image',
      poolName: string,
      imageName: string,
      namespace = ''
    ) {
      const template = field === 'pool' ? component.poolNameTpl : component.imageNameTpl;

      const view = template.createEmbeddedView({
        data: {
          value: field === 'pool' ? poolName : imageName,
          row: {
            rbd_pool_name: poolName,
            rbd_image_name: imageName,
            rados_namespace_name: namespace
          }
        }
      });

      view.detectChanges();

      const element = view.rootNodes.find(
        (node) => node.nodeType === Node.ELEMENT_NODE
      ) as HTMLElement;

      const text = element.textContent.trim();
      const href = element.getAttribute('href');

      view.destroy();

      return { text, href };
    }

    it('should link to the pool with read permission', () => {
      component.canReadPools = true;

      const result = renderCell('pool', 'pool1', 'image1');

      expect(result.text).toBe('pool1');
      expect(result.href).toContain('/pool/view/pool1');
    });

    it('should display plain pool text without read permission', () => {
      component.canReadPools = false;

      const result = renderCell('pool', 'pool1', 'image1');

      expect(result.text).toBe('pool1');
      expect(result.href).toBeNull();
    });

    it('should link to an image in the default namespace', () => {
      component.canReadImages = true;

      const result = renderCell('image', 'pool1', 'image1');

      expect(result.text).toBe('image1');

      const segments = TestBed.inject(Router)
        .parseUrl(result.href!)
        .root.children.primary.segments.map((segment) => segment.path);

      expect(segments).toEqual(['block', 'rbd', 'pool1%2Fimage1', 'overview']);
    });

    it('should preserve the RADOS namespace in image links', () => {
      component.canReadImages = true;

      const result = renderCell('image', 'pool1', 'image1', 'ns1');

      const segments = TestBed.inject(Router)
        .parseUrl(result.href!)
        .root.children.primary.segments.map((segment) => segment.path);

      expect(segments).toEqual(['block', 'rbd', 'pool1%2Fns1%2Fimage1', 'overview']);
    });

    it('should display plain image text without read permission', () => {
      component.canReadImages = false;

      const result = renderCell('image', 'pool1', 'image1');

      expect(result.text).toBe('image1');
      expect(result.href).toBeNull();
    });

    it('should not create an image link when the pool is missing', () => {
      component.canReadImages = true;

      const result = renderCell('image', '', 'image1');

      expect(result.text).toBe('image1');
      expect(result.href).toBeNull();
    });

    it('should display a placeholder for a missing image name', () => {
      component.canReadImages = true;

      const result = renderCell('image', 'pool1', '');

      expect(result.text).toBe('-');
      expect(result.href).toBeNull();
    });
  });
});
