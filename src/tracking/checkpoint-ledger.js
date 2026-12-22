import { checkpointRequired } from './checkpoint-policy.js';

const decimal=/^[1-9][0-9]{0,18}$/;
const copy=state=>structuredClone(state);

/**
 * In-process staging ledger for the proposed adaptive writer. Keep one
 * observation pending per vehicle. No compliance reducer is skipped: callers
 * supply a full validated next state, already processed by the existing
 * reducer. The durable checkpoint and event must be acknowledged when
 * required; no unacknowledged Redis update changes the accepted hot state.
 * This is a tested building block, not wired into TrackingStateWriter yet.
 */
export class CheckpointLedger {
    #fence;
    #slots=new Map();
    #blocked=new Set();
    constructor(fence) {
        if(!decimal.test(fence))throw new Error('Invalid writer fence');
        this.#fence=fence;
    }
    restore(jeepneyId, checkpoint, acceptedState) {
        if(this.#slots.has(jeepneyId))throw new Error('Already restored');
        if(checkpoint && (!Number.isFinite(checkpoint.acknowledgedAt)||!decimal.test(checkpoint.revision)))
            throw new Error('Invalid checkpoint');
        // Recovery must supply state rebuilt from historical inputs under the
        // caller's externally verified generation/lease, never just Redis stale data.
        if(acceptedState && (!decimal.test(acceptedState.revision)||acceptedState.writerFence!==this.#fence ||
           (checkpoint&&BigInt(acceptedState.revision)<BigInt(checkpoint.revision))))throw new Error('Invalid recovered state');
        const durable=checkpoint?{...checkpoint,state:copy(checkpoint.state)}:null;
        this.#blocked.delete(jeepneyId);
        this.#slots.set(jeepneyId,{durable,hot:acceptedState?{...acceptedState,state:copy(acceptedState.state)}:null,pending:null});
    }
    previous(jeepneyId) {
        const slot=this.#slots.get(jeepneyId);
        return slot?.hot ? copy(slot.hot.state) : slot?.durable ? copy(slot.durable.state) : null;
    }
    stage(jeepneyId,next,now,{event=null}={}) {
        if(this.#blocked.has(jeepneyId))throw new Error('Vehicle requires reconciliation');
        let slot=this.#slots.get(jeepneyId);
        if(!slot){this.restore(jeepneyId,null,null);slot=this.#slots.get(jeepneyId);}
        if(slot.pending)throw new Error('Outstanding observation');
        if(next.writer_fence!==this.#fence)throw new Error('Writer fence changed');
        const revision=String(BigInt(slot.hot?.revision??slot.durable?.revision??'0')+1n);
        if(!decimal.test(revision))throw new Error('Invalid candidate revision');
        const checkpoint=checkpointRequired(slot.durable,next,now,{hasDurableEvent:event!==null});
        const stage={jeepneyId,revision,writerFence:this.#fence,checkpoint,event:event?copy(event):null,state:copy(next),now};
        slot.pending=stage;
        return copy(stage);
    }
    acknowledge(stage,{hotRevision,durableRevision,eventCommitted=false}) {
        const slot=this.#slots.get(stage.jeepneyId), pending=slot?.pending;
        if(!pending||pending.revision!==stage.revision||pending.writerFence!==stage.writerFence)
            throw new Error('Observation is not pending');
        if(hotRevision!==pending.revision|| (pending.checkpoint&&durableRevision!==pending.revision) ||
           (pending.event!==null&&!eventCommitted))throw new Error('Missing required acknowledgement');
        slot.hot={writerFence:pending.writerFence,revision:pending.revision,state:pending.state};
        if(pending.checkpoint)slot.durable={acknowledgedAt:pending.now,revision:pending.revision,state:pending.state};
        slot.pending=null;
    }
    abandon(stage,{durableCommitted=false}={}) {
        const slot=this.#slots.get(stage.jeepneyId);
        if(slot?.pending?.revision!==stage.revision)return;
        // A durable-only partial commit is not discardable; recovery must
        // restore the authoritative checkpoint before another observation.
        if(durableCommitted){this.#slots.delete(stage.jeepneyId);this.#blocked.add(stage.jeepneyId);throw new Error('Durable commit requires reconciliation');}
        slot.pending=null;
    }
}
