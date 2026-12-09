export type QuarantineReason = 'invalid_payload' | 'event_identity_conflict';

export type QuarantineRecord = {
  readonly consumerGroup: string;
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
  readonly reason: QuarantineReason;
  readonly payload: Buffer | null;
};

export type QuarantineWriteResult = 'quarantined' | 'duplicate';

export interface QuarantineRepository {
  save(record: QuarantineRecord): Promise<QuarantineWriteResult>;
}

export class QuarantineIdentityConflictError extends Error {
  constructor() {
    super('Quarantine message identity conflict');
    this.name = 'QuarantineIdentityConflictError';
  }
}
