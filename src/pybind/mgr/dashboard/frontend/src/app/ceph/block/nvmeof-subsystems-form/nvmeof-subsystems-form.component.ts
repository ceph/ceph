import { Component, DestroyRef, OnInit, ViewChild, ChangeDetectionStrategy } from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { NgbActiveModal } from '@ng-bootstrap/ng-bootstrap';

import { ActionLabelsI18n } from '~/app/shared/constants/app.constants';
import { ActivatedRoute, Router } from '@angular/router';
import { Step } from 'carbon-components-angular';
import { NvmeofService, SubsystemInitiatorRequest } from '~/app/shared/api/nvmeof.service';
import { TearsheetComponent } from '~/app/shared/components/tearsheet/tearsheet.component';
import {
  AUTHENTICATION,
  HOST_TYPE,
  HostStepType,
  LISTENER_MODE,
  ListenerItem,
  AuthStepType,
  DetailsStepType
} from '~/app/shared/models/nvmeof';
import { from, Observable, of } from 'rxjs';
import { NotificationService } from '~/app/shared/services/notification.service';
import { NotificationType } from '~/app/shared/enum/notification-type.enum';
import { catchError, concatMap, map, tap } from 'rxjs/operators';
import { NvmeofStateService } from '../nvmeof-state.service';

export type SubsystemPayload = {
  nqn: string;
  gw_group: string;
  subsystemDchapKey: string;
  addedHosts: string[];
  hostType: string;
  listeners: ListenerItem[];
  authType: AUTHENTICATION.Bidirectional | AUTHENTICATION.Unidirectional;
  hostDchapKeyList: Array<{ dhchap_key: string; host_nqn: string }>;
  listenerMode?: string;
  subnetMask?: string;
  useGroupNetworkMask?: boolean;
  groupNetworkMasks?: string[];
};

type StepResult = { step: string; success: boolean; error?: string };

type CreateSubsystemRequest = {
  nqn: string;
  gw_group: string;
  dhchap_key: string;
  network_mask?: string[];
  use_group_config_network_masks?: boolean;
};

type SequentialStep = { step: string; call: () => Observable<unknown> };

const STEP_LABELS = {
  DETAILS: 'Subsystem details',
  HOSTS: 'Host access control',
  AUTH: 'Authentication',
  REVIEW: 'Review'
} as const;

@Component({
  selector: 'cd-nvmeof-subsystems-form',
  templateUrl: './nvmeof-subsystems-form.component.html',
  styleUrls: ['./nvmeof-subsystems-form.component.scss'],
  changeDetection: ChangeDetectionStrategy.Eager,
  standalone: false
})
export class NvmeofSubsystemsFormComponent implements OnInit {
  action: string;
  group: string;
  steps: Step[] = [];
  title: string = $localize`Create Subsystem`;
  description: string = $localize`Subsytems define how hosts connect to NVMe namespaces and ensure secure access to storage.`;
  isSubmitLoading: boolean = false;
  private lastCreatedNqn: string;
  stepTwoValue: HostStepType = null;
  showAuthStep = true;

  @ViewChild(TearsheetComponent) tearsheet!: TearsheetComponent;

  // Review step data
  reviewNqn: string = '';
  reviewListeners: any[] = [];
  reviewListenerMode: string = '';
  reviewUseGroupNetworkMask = false;
  reviewSubnetMask: string = '';
  reviewGroupNetworkMasks: string[] = [];
  reviewHostType: string = HOST_TYPE.SPECIFIC;
  reviewAddedHosts: string[] = [];
  reviewAuthType: string = AUTHENTICATION.Unidirectional;
  reviewSubsystemDchapKey: string = '';
  reviewHostDchapKeyCount: number = 0;

  constructor(
    public actionLabels: ActionLabelsI18n,
    public activeModal: NgbActiveModal,
    private route: ActivatedRoute,
    private destroyRef: DestroyRef,
    private nvmeofService: NvmeofService,
    private notificationService: NotificationService,
    private router: Router,
    private nvmeofStateService: NvmeofStateService
  ) {}

  ngOnInit() {
    this.route.queryParams.pipe(takeUntilDestroyed(this.destroyRef)).subscribe((params) => {
      this.group = params?.['group'];
    });
    this.rebuildSteps();
  }

  onHostTypeChanged(hostType: string) {
    this.setAuthStepVisibility(this.shouldShowAuthStep(hostType));
  }

  private setAuthStepVisibility(nextShowAuth: boolean) {
    if (this.showAuthStep === nextShowAuth) return;
    this.showAuthStep = nextShowAuth;
    this.rebuildSteps();
  }

  private shouldShowAuthStep(hostType: string | null | undefined): boolean {
    return (hostType ?? HOST_TYPE.SPECIFIC) === HOST_TYPE.SPECIFIC;
  }

  populateReviewData() {
    if (!this.tearsheet) return;

    const step1 = this.tearsheet.getStepValueByLabel<DetailsStepType>(STEP_LABELS.DETAILS);
    const step2 = this.tearsheet.getStepValueByLabel<HostStepType>(STEP_LABELS.HOSTS);

    if (step1) {
      this.reviewNqn = step1.nqn ?? '';
      this.reviewListeners = step1.listeners ?? [];
      this.reviewListenerMode = step1.listenerMode ?? '';
      this.reviewUseGroupNetworkMask = !!step1.useGroupNetworkMask;
      this.reviewSubnetMask = step1.subnetMask ?? '';
      this.reviewGroupNetworkMasks = step1.groupNetworkMasks ?? [];
    }

    if (step2) {
      this.reviewHostType = step2.hostType ?? HOST_TYPE.SPECIFIC;
      this.reviewAddedHosts = step2.addedHosts ?? [];
      this.stepTwoValue = step2;
    }

    const nextShowAuth = this.shouldShowAuthStep(step2?.hostType);

    if (nextShowAuth !== this.showAuthStep) {
      this.setAuthStepVisibility(nextShowAuth);
      return;
    }

    const authStep = this.tearsheet.getStepValueByLabel<AuthStepType>(STEP_LABELS.AUTH);

    if (this.showAuthStep && authStep) {
      this.reviewAuthType = authStep.authType ?? AUTHENTICATION.Unidirectional;
      this.reviewSubsystemDchapKey = authStep.subsystemDchapKey ?? '';
      const hostKeyList = authStep.hostDchapKeyList ?? [];
      this.reviewHostDchapKeyCount = hostKeyList.filter((item) => !!item?.dhchap_key)?.length;
    } else {
      this.reviewAuthType = null;
      this.reviewSubsystemDchapKey = '';
      this.reviewHostDchapKeyCount = 0;
    }
  }

  rebuildSteps() {
    const steps: Step[] = [
      { label: STEP_LABELS.DETAILS, invalid: false },
      { label: STEP_LABELS.HOSTS, invalid: false }
    ];

    if (this.showAuthStep) {
      steps.push({ label: STEP_LABELS.AUTH, invalid: false });
    }

    steps.push({ label: STEP_LABELS.REVIEW, invalid: false });

    this.steps = steps;

    if (this.tearsheet?.currentStep >= steps.length) {
      this.tearsheet.currentStep = steps.length - 1;
    }
  }

  onSubmit(payload: SubsystemPayload) {
    this.isSubmitLoading = true;
    this.lastCreatedNqn = payload.nqn;
    const stepResults: StepResult[] = [];
    const initiatorRequest: SubsystemInitiatorRequest = {
      allow_all: payload.hostType === HOST_TYPE.ALL,
      hosts: payload.hostType === HOST_TYPE.SPECIFIC ? payload.hostDchapKeyList : [],
      gw_group: this.group
    };

    // Prepare subsystem creation request
    const createSubsystemRequest: CreateSubsystemRequest = {
      nqn: payload.nqn,
      gw_group: this.group,
      dhchap_key: payload.subsystemDchapKey
    };

    if (payload.listenerMode === LISTENER_MODE.AUTO_FETCH) {
      if (payload.useGroupNetworkMask) {
        // Keep the subsystem linked to the gateway group's masks so later
        // group updates stay in sync (do not snapshot masks into network_mask).
        createSubsystemRequest.use_group_config_network_masks = true;
      } else if (payload.subnetMask) {
        createSubsystemRequest.network_mask = [payload.subnetMask];
      }
    }

    this.nvmeofService.createSubsystem(createSubsystemRequest).subscribe({
      next: () => {
        stepResults.push({ step: this.steps[0].label, success: true });
        const sequentialSteps: SequentialStep[] = [];

        if (
          payload.listenerMode !== LISTENER_MODE.AUTO_FETCH &&
          payload.listeners &&
          payload.listeners.length > 0
        ) {
          sequentialSteps.push({
            step: $localize`Listeners`,
            call: () =>
              this.nvmeofService.createListeners(
                `${payload.nqn}.${this.group}`,
                this.group,
                payload.listeners
              )
          });
        }

        sequentialSteps.push({
          step: this.steps[1].label,
          call: () =>
            this.nvmeofService.addSubsystemInitiators(
              `${payload.nqn}.${this.group}`,
              initiatorRequest
            )
        });

        this.runSequentialSteps(sequentialSteps, stepResults).subscribe({
          complete: () => this.showFinalNotification(stepResults)
        });
      },
      error: (err) => {
        err.preventDefault();
        const errorMsg = err?.error?.detail || $localize`Subsystem creation failed`;
        this.notificationService.show(
          NotificationType.error,
          $localize`Subsystem creation failed`,
          errorMsg
        );
        this.isSubmitLoading = false;
        this.router.navigate(['block/nvmeof/subsystems'], {
          queryParams: { group: this.group }
        });
      }
    });
  }

  private runSequentialSteps(steps: SequentialStep[], stepResults: StepResult[]): Observable<void> {
    return from(steps).pipe(
      concatMap((step) =>
        step.call().pipe(
          tap(() => stepResults.push({ step: step.step, success: true })),
          catchError((err) => {
            err.preventDefault();
            const errorMsg = err?.error?.detail || '';
            stepResults.push({ step: step.step, success: false, error: errorMsg });
            return of(null);
          })
        )
      ),
      map(() => void 0)
    );
  }

  private showFinalNotification(stepResults: StepResult[]) {
    this.isSubmitLoading = false;

    const hasFailure = stepResults.some((r) => !r.success);
    const type = hasFailure ? NotificationType.error : NotificationType.success;
    const title = hasFailure
      ? $localize`Subsystem created (with errors)`
      : $localize`Subsystem created`;

    const messageLines = stepResults.map((stepResult) =>
      stepResult.success
        ? $localize`${stepResult.step}:step: created successfully`
        : $localize`${stepResult.step}:step: failed (${stepResult.error}:error:)`
    );

    this.notificationService.show(type, title, messageLines.join('<br>'));
    if (stepResults[0]?.success) {
      this.nvmeofStateService.requestRefresh();
    }
    this.router.navigate(['block/nvmeof/subsystems'], {
      queryParams: {
        group: this.group,
        nqn: stepResults[0]?.success ? this.lastCreatedNqn : null
      }
    });
  }
}
