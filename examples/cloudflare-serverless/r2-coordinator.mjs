// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import{profileResult}from'./phase-profile.mjs';
import {bindReadLease,readLeaseRemaining} from "../../zig/lib/objectstore/wasm/read-view-lease.mjs";
import {withReadView} from "./read-view.mjs";
import {ObjectStoreError} from "../../zig/lib/objectstore/wasm/r2.mjs";
import {withNativeReadPreparation} from "./native-read-plan.mjs";
import {withPointReadLane} from "./point-read-lane.mjs";
import {reserveIoBranch} from "./io-branch.mjs";
import {immutableReadWave} from "../../zig/lib/objectstore/wasm/immutable-read-wave.mjs";
import {readAheadBudgetFor} from "../../zig/lib/objectstore/wasm/read-ahead.mjs";
import {edgeCacheForEnv} from "./edge-immutable-cache.mjs";
import {actorOwner} from "./actor-owner.mjs";
import {normalizeReadHints,writeReadHints} from "./publication-read-hints.mjs";
import {FreshReadAdmissions} from "./fresh-read-admissions.mjs";
import {metadataObjectCall} from "./metadata-object-call.mjs";
import {applyPublication} from "./prepared-publication.mjs";
import {CriticalPath} from "./trace.mjs";
import {nextPublicationBudget,readPublicationBudget,publicationAdmission,publicationSupportsSlices} from "./publication-budget.mjs";
import {encode} from "./r2-coordinator-store.mjs";
import {publicationKeys,publicationCall,publicationSnapshot} from "./publication-view.mjs";
import {metadataKernel,readObservationKernel,buildKernel,residentKernel,enableOwnerReads,sharedCache,boundRows,kernelMetrics} from "./kernels.mjs";
import {MaintenanceTickets} from "./maintenance-tickets.mjs";
import {compactionIdentity,readCompactionReceipt,beginCompactionReceipt,finishCompactionReceipt} from "./compaction-receipt.mjs";
import {PreparedWal} from "./prepared-wal.mjs";
import {withPointReadDependencies} from '../../zig/lib/objectstore/wasm/point-read.mjs';
import{CommittedHeaders}from"../../zig/lib/objectstore/wasm/committed-headers.mjs";
import{reserveInput}from"./request-pool.mjs";
import{ReadCohorts}from"./read-cohorts.mjs";
import{ImmutableFlights}from"../../zig/lib/objectstore/wasm/immutable-flights.mjs";
import{DurableServingBootstrap}from"./durable-serving-bootstrap.mjs";
import {ResidentTail} from "./resident-tail.mjs";
import {OptimisticWal} from "./optimistic-wal.mjs";
import {metadataKeys} from "./read-view.mjs";
import {MutationGroups} from "./mutation-groups.mjs";
import {metadataCollectionDue} from "./maintenance-policy.mjs";
import {instrumentTransport} from "./performance.mjs";
import {PublicationScheduler} from "./publication-scheduler.mjs";
import {tenantEnvs} from "./tenants.mjs";
import {captureReadView,inlineReadSet} from "./read-view.mjs";
import {createR2Transport} from "../../zig/lib/objectstore/wasm/r2.mjs";
import {withCommitCoordinator} from "../../zig/lib/objectstore/wasm/coordinated.mjs";
import {openAuthority, activateR2,coordinatorAuthorityMode,isObjectStoreAuthority} from "./coordinator-authority.mjs";
import {DurableObject} from "cloudflare:workers";
import module from "./dist/antfly-serverless.wasm";
import {AuthorityAdmission} from "./authority-admission.mjs";
import {placementStorageProbe} from "./placement-probe.mjs";
import {placementEnv} from "./runtime-placement.mjs";
import {R2CoordinatorStore} from "./r2-coordinator-store.mjs";
import {migrateCoordinator, MIGRATION} from "./r2-coordinator-migration.mjs";
import {collectCoordinator} from "./r2-coordinator-gc.mjs";
import {R2CollectionJournal} from "./r2-collection-journal.mjs";
export class R2CommitCoordinator extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    env=placementEnv(env);
    if (!env.ANTFLY_INCARNATION) throw new Error("CoordinatorNamespaceRequired");
    if(env.ANTFLY_TENANTS){const binding=env.COMMITS;env=tenantEnvs(env).find(candidate=>binding.idFromName(candidate.ANTFLY_INCARNATION).equals(ctx.id));if(!env)throw new Error("UnknownTenant");}
    this.env = env;
    if(env.RESIDENT_READ_COHORTS==="true"&&env.RESIDENT_READ_STATE!=="true")throw Error("InvalidResidentConfiguration");
    if(env.RESIDENT_SERVING==="true")enableOwnerReads({shared:env.RESIDENT_SHARED_KERNELS==="true"});
    // A stable provider ID routes requests, but a new native term must fence
    // late external PUTs from a terminated instance before resident reads start.
    const instanceId=crypto.randomUUID(),owner=env.RESIDENT_SERVING==="true"?undefined:actorOwner(ctx.id.toString(),env.WORKER_VERSION?.id,env.COORDINATOR_STORAGE_ID??env.ANTFLY_INCARNATION);
    this.store = new R2CoordinatorStore(module, env.DATABASE, env.COORDINATOR_STORAGE_ID ?? env.ANTFLY_INCARNATION,{readBatch:env.NATIVE_METADATA_READ_BATCH!=="false",owner,exclusiveOwnerId:ctx.id.toString(),inlineReadSet:env.INLINE_METADATA_ROOTS==="true"?inlineReadSet(env.ANTFLY_INCARNATION,{servingBootstrap:env.RESIDENT_COLD_PIPELINE==="true"}):undefined,remoteCache:edgeCacheForEnv(env,{background:promise=>ctx.waitUntil(promise)}),kernel:metadataKernel,readKernel:readObservationKernel(),cache:sharedCache,boundRows,background:promise=>ctx.waitUntil(promise),onMetrics:sample=>{if(env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.coordinator",...sample,...kernelMetrics(),actor_instance_id:instanceId}));}});
    if(env.REPLAY_COST_CHECKPOINTS==="true"&&this.store.idleCheckpoint)this.store.idleCheckpoint.replayCost=()=>({bytes:this.store.replayBytes??0,waves:Math.ceil(Math.min(64,Math.max(0,(this.store.state?.revision??0)-this.store.idleCheckpoint.last))/4)});
    this.servingTail=new ResidentTail({onCharge:bytes=>{this.store.servingTailBytes=bytes;if(bytes)this.store.boundRows?.(this.store);while(this.store.rows.size&&this.store.rowBytes+this.store.hintBytes+this.store.cursorHintBytes+bytes>this.store.rowBudgetBytes){const key=this.store.rows.keys().next().value;this.store.rowBytes-=this.store.rows.get(key).bytes;this.store.rows.delete(key);}}});
    this.store.clearServingTail=()=>this.servingTail.clear();
    this.serviceStore = Object.create(this.store);
    this.serviceStore.transaction = run => this.transaction(run);
    this.maintenanceStore=Object.create(this.store);this.maintenanceStore.transaction=run=>this.transaction(run,{priority:"maintenance"});
    this.publication=new PublicationScheduler(this.maintenanceStore,env.ANTFLY_INCARNATION);
    this.maintenance=new MaintenanceTickets(this.maintenanceStore);
    this.journal = new R2CollectionJournal(this.maintenanceStore);
    if(env.RESIDENT_DURABLE_BOOTSTRAP==="true")this.store.durableBootstrap=new DurableServingBootstrap(ctx.storage,env,ctx.id.toString(),{onError:sample=>{if(env.LOG_METRICS==="true")console.log(JSON.stringify(sample));}});
    this.authorityAdmission=new AuthorityAdmission(async()=>{
      const trace=new CriticalPath({scope:"bootstrap:config"});
      try{
        if(this.store.ownerReady)await trace.span("owner_identity",()=>this.store.ownerReady);
        const local=await trace.span("provider_storage_get",()=>this.store.durableBootstrap?.authority());if(local)return local;
        const result=await trace.span("object_authority",()=>openAuthority(env,coordinatorAuthorityMode(env)));
        await trace.span("provider_storage_adopt",()=>this.store.durableBootstrap?.adopt(result));return result;
      }finally{trace.emit(env.LOG_METRICS==="true");}
    });
    if(env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.actor_started",role:"writer",actor_id:ctx.id.toString(),actor_instance_id:instanceId,version:env.WORKER_VERSION?.id,owner_identity:env.RESIDENT_SERVING==="true"?"instance-term":owner?"actor-version":"ephemeral",...kernelMetrics()}));
  }
  async ensureAuthority(trace){
    if(this.store.durableBootstrap?.entry?.blocked)throw Error("CoordinatorMigrationRequired");
    if(!this.authority){
      const authority=await(trace?trace.span("authority_config",()=>this.authorityAdmission.get()):this.authorityAdmission.get());
      this.store.configureAuthority(authority.descriptor);
      const restore=()=>this.store.restoreDurableRead({onStage:trace?sample=>trace.stage({...sample,name:"bootstrap_"+sample.name}):undefined});
      await(trace?trace.span("bootstrap_restore",restore):restore());this.authority??=authority;
    }
    return this.authority;
  }
  async checkpointDurableServing(){await this.ensureAuthority();return this.store.flushDurableCheckpoint();}
  async freezeDurableServing(){
    await this.ensureAuthority();if(!this.store.durableBootstrap)throw Error("DurableBootstrapStorageRequired");this.store.freezeRequested=true;
    const deadline=Date.now()+30000;
    while(this.store.running||this.store.pending.length||this.store.snapshotReaders||this.store.ioDrain||this.store.idleCheckpoint?.pending||this.store.durableCheckpoint?.pending){if(Date.now()>=deadline)throw Error("DeadlineExceeded");await new Promise(r=>setTimeout(r,2));}
    await this.store.durableBootstrap.freeze();this.store.durableReadState=null;this.store.acquired=false;return{frozen:true};
  }
  async lookupResident(input,{trace_id,cohort,requestWall:submittedWall,requestMono:submittedMono}={}) {
    if(this.env.RESIDENT_READ_COHORTS==="true"&&!cohort&&input.op==="lookup"&&input.cursor==null&&!input.filters?.length&&typeof input.doc_id==="string"&&input.doc_id.isWellFormed()&&(input.required_visibility==null||typeof input.required_visibility==="string")&&new TextEncoder().encode(JSON.stringify(input)).length<=4096){
      this.readCohorts??=new ReadCohorts(async members=>{
        const result=await this.lookupResident(members[0].input,{trace_id:members[0].traceId,cohort:members,requestWall:Math.min(...members.map(m=>m.wall)),requestMono:Math.min(...members.map(m=>m.mono))});return result.results;
      });
      const result=await this.readCohorts.submit(input,trace_id);
      if(result.__individual){return this.lookupResident(input,{trace_id,cohort:[]});}
      return result;
    }
    if(this.env.RESIDENT_SERVING!=="true"||input.op!=="lookup"||typeof input.doc_id!=="string"||input.cursor!=null)throw Error("InvalidResidentRead");
    if(input.filters?.length)throw Error("FilterCapabilityUnsupported");
    const requestWall=submittedWall??Date.now(),requestMono=submittedMono??performance.now(),deadlineMs=requestWall+30000,trace=new CriticalPath({id:trace_id,scope:"resident:lookup"});
    const physical={};let metrics,succeeded=false,promotions=0;
    try{
    await trace.span("authority_ready",()=>this.ensureAuthority(trace));
    const keys=this.residentKeys??=await metadataKeys(this.env.ANTFLY_INCARNATION);
    const captured=await trace.span("owner_admission",()=>this.store.ownerRead(async tx=>{
      const migration=await tx.get(MIGRATION);
      if(migration&&migration.phase!=="active"||this.env.COORDINATOR_MIGRATION_REQUIRED==="true"&&!migration)throw Error("CoordinatorMigrationRequired");
      const view=await captureReadView(tx,this.env.RESIDENT_COLD_PIPELINE==="true"?{...keys,hints:null}:keys,{allow_ephemeral_pin:true,read_lease_policy:this.authority.descriptor.read_lease_policy,lease_observed_at_ms:Date.now()});
      const epoch=tx.snapshot().epoch;const boot=this.env.RESIDENT_BOOTSTRAP==="true"?await tx.get("__antfly_serving_boot/"+this.env.ANTFLY_INCARNATION):null;return{view,epoch,boot,tail:this.servingTail.snapshot(tx.snapshot().owner)};
    },{deadlineMs,traceId:trace.id,...(this.env.RESIDENT_COLD_PIPELINE==="true"?{prefetchKeys:[MIGRATION,keys.head,keys.wal,keys.floor,...(this.env.RESIDENT_BOOTSTRAP==="true"?["__antfly_serving_boot/"+this.env.ANTFLY_INCARNATION]:[])]}:{})}));
    // Hash only owned captured bytes outside the sequencing queue.
    const raw=new TextEncoder().encode(JSON.stringify(["antfly.resident.cut.v1",this.env.ANTFLY_INCARNATION,this.authority.descriptor.serving.owner_id,this.store.namespace,captured.epoch,captured.view.version,captured.view.entries.filter(([key])=>key===keys.head||key===keys.wal||key===keys.floor)]));
    captured.cut=Array.from(new Uint8Array(await trace.span("cut_hash",()=>crypto.subtle.digest("SHA-256",raw))));
    if(captured.view.lease&&!bindReadLease(captured.view,{started:requestMono}))throw Error("ManifestReadLeaseExpired");
    let lastWall=requestWall,lastMono=requestMono;
    const check=()=>{const wall=Date.now(),mono=performance.now();if(wall<lastWall||mono<lastMono||wall>=deadlineMs||mono-requestMono>=30000||captured.view.lease&&readLeaseRemaining(captured.view)<=0)throw Error("ManifestReadLeaseExpired");lastWall=wall;lastMono=mono;return Math.min(deadlineMs-wall,requestMono+30000-mono,captured.view.lease?readLeaseRemaining(captured.view):Infinity);};
    const bootstrapHeaders=await trace.span("bootstrap_headers",()=>CommittedHeaders.prepare(captured.boot,this.env.ANTFLY_INCARNATION,captured.view.version,{onStage:sample=>trace.stage(sample)}));
    const rawTransport=instrumentTransport(createR2Transport({database:this.env.DATABASE}),physical),wrapTransport=up=>withReadView(this.store.dataCache.wrap(bootstrapHeaders(up),this.env.ANTFLY_INCARNATION,{protect:true}),{openReadView:()=>{throw Error("ResidentReadViewMissing");}},this.env.ANTFLY_INCARNATION,{initial:captured.view});
      let loadTransport=wrapTransport(rawTransport);
      if(this.env.RESIDENT_FETCH_COALESCE==="true"){
        this.immutableFlights??=new ImmutableFlights({reserve:reserveInput,onCharge:bytes=>{this.store.servingFlightBytes=bytes;}});
        loadTransport=this.immutableFlights.wrap(loadTransport,this.store.namespace,{deadlineMs});
      }
      check();
      const acquire=run=>withPointReadLane(residentKernel,run,{fairKey:this.env.ANTFLY_INCARNATION,priority:"interactive",deadlineMs,kernelVariant:"compact",memoryReservationBytes:16*1024*1024,affinityKey:"resident/"+this.env.ANTFLY_INCARNATION,beforePromote:check,onPromote:()=>{promotions++;},onStage:s=>trace.stage(s)});
      const execute=async(host,phase={transport:wrapTransport(loadTransport)})=>{
        if(host.residentReadABI!==1||this.env.RESIDENT_READ_STATE==="true"&&host.residentStateABI!==1)throw Error("ResidentReadModuleRequired");
        check();return host.request({op:"lookup",doc_id:input.doc_id,...(!cohort?.length&&input.required_visibility!=null?{required_visibility:input.required_visibility}:{}),resident_cut:captured.cut,...(cohort?.length?{resident_docs:cohort.map(m=>({doc_id:m.input.doc_id,required_visibility:m.input.required_visibility??null}))}:{}),...(this.env.RESIDENT_READ_STATE==="true"?{resident_read_state:true,resident_tail:captured.tail,...(phase.nativeReadGraph?{native_read_graph:true}:{})}:{}),...(phase.nativeReadYield?{native_read_yield:true}:{}),native_read_state:true,wal_document_index:this.env.WAL_DOCUMENT_INDEX==="true",wal_inline_tail:this.env.WAL_INLINE_TAIL==="true",bounded_manifest_reads:true,working_set_bytes:Math.min(8*1024*1024,Number(this.env.READER_WORKING_SET_BYTES??8*1024*1024)),bucket:"database",prefix:"antfly",namespace:this.env.ANTFLY_INCARNATION},{...phase,storageScope:this.env.DATABASE,background:p=>this.ctx.waitUntil(p),deadlineMs,fairKey:this.env.ANTFLY_INCARNATION,priority:"interactive",onMetrics:sample=>{phase.onMetrics?.(sample);const prior=metrics;metrics=prior?{...sample,operations:prior.operations+sample.operations,transferred_bytes:prior.transferred_bytes+sample.transferred_bytes,elapsed_ms:prior.elapsed_ms+sample.elapsed_ms,io_wait_ms:prior.io_wait_ms+sample.io_wait_ms,resident_read_cache_hits:prior.resident_read_cache_hits+sample.resident_read_cache_hits,working_set_peak_bytes:Math.max(prior.working_set_peak_bytes??0,sample.working_set_peak_bytes??0)}:sample;},onIoSettled:sample=>{if(this.env.LOG_METRICS==="true")console.log(JSON.stringify(sample));}});
      };
      const result=this.env.NATIVE_POINT_CONTINUATIONS==="true"?await withPointReadDependencies({graphRead:this.env.RESIDENT_COLD_PIPELINE==="true",reserveTranscript:bytes=>reserveInput(bytes,{floorBytes:4*1024*1024}),kernel:residentKernel,acquire,execute,transport:loadTransport,wrapTransport,fairKey:this.env.ANTFLY_INCARNATION,deadlineMs,remainingMs:check,onStage:s=>trace.stage(s),background:p=>this.ctx.waitUntil(p),onUsage:usage=>{if(metrics)metrics={...metrics,...usage};},onMetrics:sample=>{if(this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.point_dependency",trace_id:trace.id,...sample}));}}):await acquire(host=>execute(host));
      check();succeeded=true;return profileResult(result,trace,this.env,{physical,metrics,callers:cohort?.length??1,traceIds:cohort?.map(m=>m.traceId)});
    }catch(error){trace.error("resident",error);throw error;}finally{if(metrics&&this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.operation",resident_owner:true,resident_cohort_size:cohort?.length??1,resident_cohort_trace_ids:cohort?.map(m=>m.traceId)??null,resident_capacity_promotions:promotions,op:"lookup",role:"interactive",trace_id:trace.id,...metrics,...kernelMetrics(),physical,operation_outcome:succeeded?"ok":"error"}));trace.emit(this.env.LOG_METRICS==="true");}
  }
  requestMaintenance(kind,jobId){return this.maintenance.request(kind,jobId);}
  validMaintenance(kind,ticket,jobId){return this.maintenance.valid(kind,ticket,jobId);}
  advanceMaintenance(kind,ticket,jobId){return this.maintenance.advance(kind,ticket,jobId);}
  finishMaintenance(kind,ticket){return this.maintenance.finish(kind,ticket);}
  abandonMaintenance(kind,ticket){return this.maintenance.abandon(kind,ticket);}
  requestPublication(force=false){return this.publication.request({force});}
  validPublication(id){return this.publication.valid(id);}
  abandonPublication(id){return this.publication.abandon(id);}
  finishPublication(id,watermark){return this.publication.finish(id,watermark);}
  openReadView(options={}) {
    const observedAt=Date.now();
    this.readAdmissions??=new FreshReadAdmissions({delayMs:Number(this.env.READ_VIEW_BATCH_MS??2)});
    return this.readAdmissions.run(options.immutable===false?JSON.stringify(["metadata",options.version??"latest"]):JSON.stringify([options.version??"latest",options.durable_pin===true]),async(traceIds,close)=>{
      await this.ensureAuthority();
      const capture=async tx=>{
        const keys=await metadataKeys(this.env.ANTFLY_INCARNATION);
        const[migration]=await tx.getMany([MIGRATION,keys.head,keys.wal,keys.floor,...(options.immutable===false?[]:[keys.hints])]);
        if(migration&&migration.phase!=="active"||this.env.COORDINATOR_MIGRATION_REQUIRED==="true"&&!migration||!isObjectStoreAuthority(this.authority.descriptor.mode))throw Error("CoordinatorMigrationRequired");
        return captureReadView(tx,keys,{...options,lease_observed_at_ms:observedAt,allow_ephemeral_pin:this.store.rootBackend!=="journal",read_lease_policy:this.env.FENCED_READ_LEASES!=="false"||this.store.rootBackend!=="journal"?this.authority.descriptor.read_lease_policy:undefined});
      };
      if(this.env.READ_ONLY_SNAPSHOTS==="false")close();
      return(this.store.ownerMvcc?this.store.readOnly(capture,{ownerCurrent:true,traceId:options.trace_id,traceIds,onAdmission:close,deadlineMs:options.deadlineMs}):this.env.READ_ONLY_SNAPSHOTS==="false"?Promise.reject(Error("ReadSnapshotNeedsAdmission")):this.store.readOnly(capture,{traceId:options.trace_id,traceIds,onAdmission:close,deadlineMs:options.deadlineMs,priority:options.immutable===false?"commit":"interactive"})).catch(error=>{
        close();if(!/ReadSnapshotNeeds(?:Admission|Pin)/.test(String(error)))throw error;
        return this.transaction(capture,{traceId:options.trace_id,deadlineMs:options.deadlineMs});
      }).then(view=>options.immutable!==false&&!view.immutable&&this.store.readHints?.version===view.version?{...view,immutable:structuredClone(this.store.readHints.records)}:view);
    },options.trace_id,{untilAdmission:true,admissionClass:options.immutable===false?"commit":"read"});
  }
  async nativePublication(tx,op,lease,owner=lease?.owner){
    const keys=await metadataKeys(this.env.ANTFLY_INCARNATION),names=[keys.head,keys.progress+"HEAD_FENCE"],values=await tx.getMany(names),records=new Map(names.map((key,i)=>[key,values[i]]));
    // No recursive metadata-kernel acquisition: the tiny native lease action
    // operates only on these transaction-owned copies and writes the overlay.
    const local={get:async key=>{if(!records.has(key))throw Error("PublicationLeaseKeyUnsupported");return structuredClone(records.get(key));},put:(key,value)=>{if(!records.has(key))throw Error("PublicationLeaseKeyUnsupported");records.set(key,structuredClone(value));tx.put(key,value);}};
    const transport=withCommitCoordinator(async request=>{if(request.op!=="bucket_exists")throw Error("PublicationLeaseIoUnsupported");return{json:{exists:true}};},{objectCall:(request,body)=>this.objectCallInTransaction(local,request,body)});
    return metadataKernel.request({op,publication_owner:owner,publication_lease:lease??null,bucket:"database",prefix:"antfly",namespace:this.env.ANTFLY_INCARNATION},{transport,storageScope:this.env.DATABASE,fairKey:this.store.namespace,priority:"maintenance",deadlineMs:Date.now()+5000});
  }
  async beginPublication(maximum,continuations=false){
    if(!Number.isSafeInteger(maximum)||maximum<1||maximum>256)throw Error("InvalidPublicationBudget");
    const keys=await publicationKeys(this.env.ANTFLY_INCARNATION,continuations);
    return this.transaction(async tx=>{
      const lease=await this.nativePublication(tx,"publication_acquire",null,crypto.randomUUID());
      await captureReadView(tx,await metadataKeys(this.env.ANTFLY_INCARNATION),{immutable:false});
      return{format:continuations?3:2,lease,posting_limit:await tx.get("__antfly_publication_quantum_limit")??4096,...await publicationAdmission(tx,maximum,this.env),entries:await publicationSnapshot(tx,keys)};
    },{priority:"maintenance"});
  }
  compactionIdentity(id){return compactionIdentity(id,{max_documents:Number(this.env.COMPACTION_MAX_DOCUMENTS??1000),max_artifact_bytes:Number(this.env.COMPACTION_MAX_ARTIFACT_BYTES??4*1024*1024)});}
  async compactionStatus(id){
    const identity=await this.compactionIdentity(id);
    return this.transaction(async tx=>{const prior=await readCompactionReceipt(tx,identity);return prior?.state==="complete"?{state:"complete",result:prior.result}:{state:prior?.state??"unknown"};});
  }
  async beginCompaction(id){
    const identity=await this.compactionIdentity(id),keys=await publicationKeys(this.env.ANTFLY_INCARNATION);
    return this.transaction(tx=>beginCompactionReceipt(tx,identity,async()=>{
      const lease=await this.nativePublication(tx,"publication_acquire",null,crypto.randomUUID());
      await captureReadView(tx,await metadataKeys(this.env.ANTFLY_INCARNATION),{immutable:false});
      return{format:2,lease,budget:16,entries:await publicationSnapshot(tx,keys)};
    }),{priority:"maintenance"});
  }
  async finalizeCompaction(id,batch,result,readHints){
    const identity=await this.compactionIdentity(id),keys=await publicationKeys(this.env.ANTFLY_INCARNATION);
    let prepared={};
    if(this.env.RESIDENT_SERVING==="true"){
      await this.ensureAuthority();
      const deadlineMs=Date.now()+30000;
      const prior=await this.store.ownerRead(tx=>readCompactionReceipt(tx,identity),{deadlineMs});
      // Reserve the complete read-admission allowance in the original parent
      // budget. A completed receipt may outlive its collected manifest.
      const limits={deadlineMs,ioBudget:{operations:254,bytes:8*1024*1024}};
      prepared=prior?.state==="complete"?limits:await this.prepareResidentPublication(batch,limits,readHints);
    }
    return this.transaction(tx=>finishCompactionReceipt(tx,identity,batch,result,async receipt=>{
      await this.nativePublication(tx,"publication_validate",batch?.lease);
      const entries=await publicationSnapshot(tx,keys);
      await applyPublication(tx,entries.map(([key])=>key),batch);
      const head=await tx.get(keys[0]),version=head?new TextDecoder().decode(head.body).trim():"0";
      if(version!==receipt.version)throw Error("InvalidCompactionResult");
      const written=batch.writes.find(([key])=>key===keys[0]);
      if(receipt.published!==Boolean(written))throw Error("InvalidCompactionResult");
      if(written&&this.env.RESIDENT_BOOTSTRAP==="true"){if(prepared.boot)tx.put("__antfly_serving_boot/"+this.env.ANTFLY_INCARNATION,prepared.boot);else tx.delete("__antfly_serving_boot/"+this.env.ANTFLY_INCARNATION);}
      if(written)writeReadHints(tx,this.env.ANTFLY_INCARNATION,version,readHints);
      if(!(await this.nativePublication(tx,"publication_release",batch.lease)).released)throw Error("WorkLeaseLost");
    }),{priority:"maintenance",...prepared});
  }
  async prepareResidentPublication(batch,limits={},readHints){
    if(this.env.RESIDENT_SERVING!=="true")return{};
    await this.ensureAuthority();
    const head=batch?.writes?.find(([key])=>key===`antfly/progress/${this.env.ANTFLY_INCARNATION}/HEAD`);
    if(!head)return limits;
    const version=new TextDecoder().decode(head[1].body).trim();
    if(!/^[1-9][0-9]{0,19}$/.test(version)||BigInt(version)>18446744073709551615n)throw Error("InvalidPublicationVersion");
    const boot=new CommittedHeaders(this.env.ANTFLY_INCARNATION,version,{routing:this.env.RESIDENT_COLD_PIPELINE==="true"});
    if(this.env.RESIDENT_COLD_PIPELINE==="true")for(const[key,row]of normalizeReadHints(this.env.ANTFLY_INCARNATION,version,readHints)?.records??[])boot.offer({op:"get",bucket:"database",key},{body:row.body,json:{etag:row.etag}});
    const ioBudget=limits.ioBudget??{operations:0,bytes:0},deadlineMs=limits.deadlineMs??Date.now()+30000,physical={};let metrics,capacity=false,supported=false;
    // Opportunistic immutable preparation leaves a lane for actual reads and
    // runs outside the metadata sequencing queue. No current view is invented.
    if(residentKernel.reservedBytes||residentKernel.pending.length)return{ioBudget,deadlineMs,...(this.env.RESIDENT_COLD_PIPELINE==="true"?{boot:await boot.encodeCompressed()}:{})};
    const cache=this.store.dataCache.wrap(instrumentTransport(createR2Transport({database:this.env.DATABASE}),physical),this.env.ANTFLY_INCARNATION,{preserveProtected:true});
    const immutable=withNativeReadPreparation(cache,{manifestKey:`antfly/manifests/${this.env.ANTFLY_INCARNATION}/manifests/${version}.bin`});
    const transport=async(request,body)=>{
      try{const bounded={...request,...(['get','head'].includes(request.op)?{max_response_bytes:Math.min(128*1024,request.max_response_bytes??128*1024)}:{})};const result=await immutable(bounded,body);if(this.env.RESIDENT_BOOTSTRAP==="true")boot.offer(bounded,result);return result;}
      catch(error){if(error instanceof ObjectStoreError&&error.status===4&&/^(?:object|cached) response exceeds budget$/.test(error.message))capacity=true;throw error;}
    };
    let result;
    try{
      result=await withPointReadLane(residentKernel,host=>{
        if(host.immutablePreparationABI!==1)return;
        supported=true;
        return host.request({op:"lookup",doc_id:"",native_read_plan_mode:true,native_immutable_manifest_version:version,bucket:"database",prefix:"antfly",namespace:this.env.ANTFLY_INCARNATION},{transport,storageScope:this.env.DATABASE,background:p=>this.ctx.waitUntil(p),deadlineMs,maxOperations:254,maxTransferBytes:1024*1024,onMetrics:sample=>{metrics=sample;ioBudget.operations+=sample.operations;ioBudget.bytes+=sample.transferred_bytes;},onIoSettled:sample=>{if(this.env.LOG_METRICS==="true")console.log(JSON.stringify(sample));}});
      },{tryOnly:true,preparationOnly:true,fairKey:this.env.ANTFLY_INCARNATION,priority:"maintenance",deadlineMs,kernelVariant:"compact",memoryReservationBytes:16*1024*1024});
    }catch(error){if(!(capacity&&error?.message==="ObjectIoBudgetExceeded"))throw error;}
    finally{if(this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.resident_publication_prewarm",supported,prepared:result?.__read_headers_prepared===true,capacity_skip:capacity,...metrics,physical,...kernelMetrics()}));}
    return{ioBudget,deadlineMs,boot:this.env.RESIDENT_COLD_PIPELINE==="true"?await boot.encodeCompressed():boot.encode()};
  }
  async finalizePublication(batch,observation,readHints){
    const finalizeStarted=performance.now();
    const keys=await publicationKeys(this.env.ANTFLY_INCARNATION,batch?.format===3),prepared=await this.prepareResidentPublication(batch,{},readHints);
    const result=await this.transaction(async tx=>{
      await this.nativePublication(tx,"publication_validate",batch?.lease);
      const entries=await publicationSnapshot(tx,keys);
      await applyPublication(tx,entries.map(([key])=>key),batch);
      const head=batch.writes.find(([key])=>key===`antfly/progress/${this.env.ANTFLY_INCARNATION}/HEAD`);
      if(head){if(this.env.RESIDENT_BOOTSTRAP==="true"){if(prepared.boot)tx.put("__antfly_serving_boot/"+this.env.ANTFLY_INCARNATION,prepared.boot);else tx.delete("__antfly_serving_boot/"+this.env.ANTFLY_INCARNATION);}}
      if(head&&observation?.records>0)tx.delete("__antfly_publication_requires_slice");
      if(head)writeReadHints(tx,this.env.ANTFLY_INCARNATION,new TextDecoder().decode(head[1].body).trim(),readHints);
      if(!(await this.nativePublication(tx,"publication_release",batch.lease)).released)throw Error("WorkLeaseLost");
      if(this.env.PUBLICATION_ADAPTIVE_SLICES==="true"&&Number.isSafeInteger(observation?.posting_quantum)&&observation.posting_quantum>=1&&observation.posting_quantum<=4096)tx.put("__antfly_publication_quantum_limit",observation.posting_quantum);
      if(observation&&Number.isFinite(observation.elapsed_ms)&&observation.elapsed_ms>=0&&Number.isInteger(observation.records)&&observation.records>=1&&observation.records<=256){
        const maximum=Number(this.env.PUBLICATION_RECORDS??16),target=Number(this.env.PUBLICATION_SLICE_MS??2000);
        if(!Number.isSafeInteger(target)||target<250||target>10000)throw Error("InvalidPublicationSlice");
        const current=await readPublicationBudget(tx,maximum);
        // Add preparation and validation to the same observation; the 25%
        // deadline guard reserves headroom for the remaining durable commit.
        const feedback={...observation,elapsed_ms:observation.elapsed_ms+performance.now()-finalizeStarted};
        const next=nextPublicationBudget(current,maximum,feedback,{targetComputeMs:target,workingSetBytes:Number(this.env.WORKING_SET_BYTES??20*1024*1024)});
        if(this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.publication_feedback",current,next,maximum,...feedback}));
        tx.put("__antfly_publication_admission_format",1);
        tx.put("__antfly_publication_budget",next);
        // A slow one-record fast batch has no smaller prefix. Use the existing
        // guarded native job for the next prefix, then reconsider fast batching.
        if(batch.format===2&&current===1&&observation.records===1&&feedback.elapsed_ms>=18000&&publicationSupportsSlices(this.env))tx.put("__antfly_publication_requires_slice",true);
      }
      return{committed:true};
    },{priority:"maintenance",...prepared});
    const head=batch.writes.find(([key])=>key===`antfly/progress/${this.env.ANTFLY_INCARNATION}/HEAD`);
    if(head)this.store.setReadHints(this.env.ANTFLY_INCARNATION,new TextDecoder().decode(head[1].body).trim(),readHints);
    return result;
  }
  abortPublication(lease){return this.transaction(tx=>this.nativePublication(tx,"publication_release",lease),{priority:"maintenance"});}
  async transaction(run,options) {
    await this.ensureAuthority();
    return this.store.transaction(async tx => {
      const migration = await tx.get(MIGRATION);
      if ((migration && migration.phase !== "active") || (this.env.COORDINATOR_MIGRATION_REQUIRED === "true" && !migration) || !isObjectStoreAuthority(this.authority.descriptor.mode)) throw new Error("CoordinatorMigrationRequired");
      return run(tx);
    },options);
  }
  async migrationStatus() {
    await this.ensureAuthority();
    const state = await this.store.transaction(async tx => await tx.get(MIGRATION) ?? {phase:"none"});
    if (state.phase === "none" && this.env.LEGACY_COMMITS && await this.env.LEGACY_COMMITS.getByName(this.env.ANTFLY_INCARNATION).frozenR2Status()) return {phase:"freeze"};
    return state.phase === "active" && !isObjectStoreAuthority(this.authority.descriptor.mode) ? {...state,phase:"cutover"} : state;
  }
  async migrateFromSqlite() {
    await this.ensureAuthority();
    if (!this.env.LEGACY_COMMITS || this.env.COORDINATOR_MIGRATION_REQUIRED !== "true") throw new Error("CoordinatorMigrationNotConfigured");
    const result = await migrateCoordinator(this.store, this.env.LEGACY_COMMITS.getByName(this.env.ANTFLY_INCARNATION), this.env.ANTFLY_INCARNATION);
    if (result.done) {
      const state = await this.store.transaction(tx => tx.get(MIGRATION));
      this.authority = await activateR2(this.env,this.authority,state.token);
      if (!isObjectStoreAuthority(this.authority.descriptor.mode)) return {has_more:true,phase:"cutover"};
    }
    return result;
  }
  async collectMetadata(jobId,{scheduled=false}={}) {
    const key="__antfly_coord_gc/policy",now=Date.now();
    if(scheduled&&!jobId){const due=await this.maintenanceStore.transaction(async tx=>{
      const active=await tx.get("__antfly_coord_gc/state");if(active)return {has_more:true,job_id:active.id};
      const prior=await tx.get(key),revision=tx.snapshot().revision;
      if(!prior){tx.put(key,{at:now,revision:revision+1});return false;}
      return metadataCollectionDue(prior,revision,now);
    });if(!due)return{done:true,skipped:true};if(typeof due==="object")return due;}
    const result=await collectCoordinator(this.maintenanceStore,this.store.bucket,Date.now,jobId);
    if(result.done&&result.stats)await this.maintenanceStore.transaction(async tx=>{
      const prior=await tx.get(key);if(prior?.job_id!==result.job_id)tx.put(key,{at:Date.now(),revision:tx.snapshot().revision+1,job_id:result.job_id,stats:result.stats});
    });return result;
  }
  publicationBudget(maximum) {
    if (!Number.isSafeInteger(maximum) || maximum < 1 || maximum > 256) throw new Error("InvalidPublicationBudget");
    return this.transaction(async tx => await readPublicationBudget(tx,maximum));
  }
  lowerPublicationBudget(maximum) {
    if (!Number.isSafeInteger(maximum) || maximum < 1 || maximum > 256) throw new Error("InvalidPublicationBudget");
    return this.transaction(async tx=>{
      const current=await readPublicationBudget(tx,maximum),next=Math.max(1,Math.floor(current/2));
      tx.put("__antfly_publication_admission_format",1);
      tx.put("__antfly_publication_budget",next);
      if(current===1&&publicationSupportsSlices(this.env))tx.put("__antfly_publication_requires_slice",true);
      if(this.env.PUBLICATION_ADAPTIVE_SLICES==="true")tx.put("__antfly_publication_quantum_limit",Math.max(1,Math.floor((await tx.get("__antfly_publication_quantum_limit")??128)/2)));
      return next;
    });
  }
  ensureEmbeddingProfile(profile) {
    if (!profile.model?.startsWith("@cf/") || !Number.isSafeInteger(profile.dimensions) || profile.dimensions < 1 || profile.dimensions > 1536 || typeof (profile.revision ?? "1") !== "string" || !(profile.revision ?? "1").length || (profile.revision ?? "1").length > 256) return false;
    return this.transaction(async tx => {
      const key = "__antfly_embedding_profile", encoded = JSON.stringify(profile), previous = await tx.get(key);
      if (previous != null) {const old = JSON.parse(previous); return old.model === profile.model && old.dimensions === profile.dimensions && (old.revision ?? "1") === (profile.revision ?? "1");}
      tx.put(key, encoded); return true;
    });
  }
  collection(op, args) {return this.journal.rpc(op, args);}
  async objectCall(request, body,readHints) {
    if (!(/\/wal-v1\/[a-f0-9]{64}\/HEAD$/.test(request.key ?? "") || /\/progress\//.test(request.key ?? ""))) return {status: 3};
    if (body.byteLength > 4096) return {status: 4};
    const result=await this.transaction(tx=>this.objectCallInTransaction(tx,request,body,readHints));
    if(result.status===0&&request.op==="put"&&request.key===`antfly/progress/${this.env.ANTFLY_INCARNATION}/HEAD`)this.store.setReadHints(this.env.ANTFLY_INCARNATION,new TextDecoder().decode(body).trim(),readHints);
    return result;
  }
  async openPublicationPlan(maximum) {
    const keys=await publicationKeys(this.env.ANTFLY_INCARNATION,true);
    // Advisory immutable preparation does not acquire a lease or extend a pin.
    // Native publication binds the eventual batch to this generation and all
    // mutations still validate the current native HEAD guard atomically.
    return this.transaction(async tx=>({posting_limit:await tx.get("__antfly_publication_quantum_limit")??4096,...await publicationAdmission(tx,maximum,this.env),entries:await publicationSnapshot(tx,keys)}),{priority:"maintenance"});
  }
  async openPublication(maximum) {
    const keys=await publicationKeys(this.env.ANTFLY_INCARNATION);
    return this.transaction(async tx=>{await captureReadView(tx,await metadataKeys(this.env.ANTFLY_INCARNATION),{immutable:false});return{...await publicationAdmission(tx,maximum,this.env),entries:await publicationSnapshot(tx,keys)};},{priority:"maintenance"});
  }
  async publicationCall(request,body,expected,readHints) {
    const keys=await publicationKeys(this.env.ANTFLY_INCARNATION,this.env.PUBLICATION_CONTINUATIONS==="true");
    const response=await this.transaction(tx=>publicationCall(tx,keys,(...args)=>this.objectCallInTransaction(...args,readHints),request,body,expected),{priority:"maintenance"});
    if(response.result.status===0&&request.op==="put"&&request.key===`antfly/progress/${this.env.ANTFLY_INCARNATION}/HEAD`)this.store.setReadHints(this.env.ANTFLY_INCARNATION,new TextDecoder().decode(body).trim(),readHints);
    return response;
  }
  async objectCallInTransaction(tx,request,body,readHints){
    const result=await metadataObjectCall(tx,request,body,(tx,collection)=>this.journal.valid(tx,collection));
    // Compaction, reindex and legacy publication use individual HEAD CAS calls.
    // Give them the same atomic read protection as prepared publication.
    if(result.status===0&&request.op==="put"&&request.key===`antfly/progress/${this.env.ANTFLY_INCARNATION}/HEAD`){writeReadHints(tx,this.env.ANTFLY_INCARNATION,new TextDecoder().decode(body).trim(),readHints);await captureReadView(tx,await metadataKeys(this.env.ANTFLY_INCARNATION),{immutable:false});}
    return result;
  }
  mutateBatch(input) {
    this.mutationGroups??=new MutationGroups((inputs,deadline,admission)=>this.commitMutations(inputs,deadline,admission),{reuseElapsedWindow:this.env.MUTATION_ELAPSED_BATCH_WINDOW==='true'});
    return this.mutationGroups.submit(input);
  }
  async commitMutations(inputs,deadline=Date.now()+30000,admission) {
    const trace=new CriticalPath({id:inputs[0]?.__trace_id,scope:"wal"}),started=performance.now(),keys=await metadataKeys(this.env.ANTFLY_INCARNATION),physical={};
    if(admission)trace.stage({name:"write_admission",duration_ms:admission.queue_wait_ms});
    let usedOperations=0,usedBytes=0;
    // Point mutations touch bounded WAL/operation-index paths. Larger groups
    // retain the full native variant and its exclusive 32 MiB reservation.
    const compactWal=inputs.length===1&&inputs[0].mutations?.length===1&&new TextEncoder().encode(JSON.stringify(inputs[0])).byteLength<=16384;
    const walWorkingBytes=compactWal?Math.min(8*1024*1024,Number(this.env.WORKING_SET_BYTES??20*1024*1024)):Number(this.env.WORKING_SET_BYTES??20*1024*1024);
    if(this.env.NATIVE_WRITE_PLAN==="true")return this.commitNativeWritePlan(inputs,deadline,{trace,compactWal,walWorkingBytes});
    this.optimisticWal??=new OptimisticWal();
    for(let attempt=0;attempt<3;attempt++){
      // The shared durable generation pin protects the manifest read during
      // preparation. New publication can only make admission more conservative.
      if(attempt===0&&this.env.OPTIMISTIC_WAL==="true"){
        const local=this.store.speculativeEntries([keys.head,keys.wal,keys.floor]);
        if(local)try{const view=await captureReadView({getMany:async names=>names.map(key=>structuredClone(local.get(key))),get:async key=>structuredClone(local.get(key)),put:()=>{throw Error("PreparationNeedsPin");}},keys,{immutable:false});this.optimisticWal.remember(view,keys.wal);}catch(error){if(error?.message!=="PreparationNeedsPin")throw error;this.optimisticWal.clear();}
      }
      const retained=attempt===0&&this.env.OPTIMISTIC_WAL==="true"&&this.store.acquired&&!this.store.ioDrain?this.optimisticWal.prepare():null;
      const view=retained??await trace.span("prepare_snapshot",()=>this.openReadView({trace_id:trace.id,immutable:false})),prepared=new PreparedWal(keys.wal,view.entries);
      const dependencies=retained?this.optimisticWal.dependencies(view,keys.wal,encode):[];
      const transport=this.store.dataCache.wrap(withCommitCoordinator(edgeCacheForEnv(this.env,{background:promise=>this.ctx.waitUntil(promise),budgetKey:()=>physical,onMetrics:sample=>{for(const[key,value]of Object.entries(sample))physical[key]=(physical[key]??0)+value;}})(instrumentTransport(createR2Transport({database:this.env.DATABASE},{maxPutBytes:4*1024*1024}),physical)),prepared),this.env.ANTFLY_INCARNATION,{preserveProtected:this.env.FOREGROUND_CACHE_POLICY==="true"});

      let result;try{result=await trace.span("wal_prepare",()=>buildKernel.request({op:"mutate",indexes_json:this.env.ANTFLY_INDEXES_JSON??"",...(this.env.WAL_DEFERRED_INDEXES==="true"?{wal_deferred_indexes:true}:{}),...(this.env.WAL_PACKED_PAGES==="true"?{wal_packed_pages:true}:{}),...(this.env.RESIDENT_READ_STATE==="true"?{resident_read_state:true}:{}),...(this.env.NATIVE_READ_STATE==="true"?{native_read_state:true}:{}),...(this.env.WAL_DOCUMENT_INDEX==="true"?{wal_document_index:true}:{}),wal_inline_tail:this.env.WAL_INLINE_TAIL==="true",namespace:this.env.ANTFLY_INCARNATION,bucket:"database",prefix:"antfly",working_set_bytes:walWorkingBytes,mutation_groups:inputs.map(input=>({mutations:input.mutations,operation_id:input.operation_id,timestamp_ns:input.timestamp_ns??"0"}))},{transport,storageScope:this.env.DATABASE,kernelVariant:compactWal?"compact":"full",memoryReservationBytes:(compactWal?16:32)*1024*1024,fairKey:this.env.ANTFLY_INCARNATION,priority:"interactive",deadlineMs:deadline,maxOperations:1024-usedOperations,maxTransferBytes:32*1024*1024-usedBytes,onStage:sample=>trace.stage(sample),onMetrics:sample=>{usedOperations+=sample.operations;usedBytes+=sample.transferred_bytes;if(this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.wal_prepare",trace_id:trace.id,...sample,physical}));}}));}catch(error){if(retained&&/^(FileNotFound|ObjectNotFound)$/.test(error?.message)){this.optimisticWal.clear();continue;}throw error;}
      // Replays still take fresh authority admission; a cached receipt never
      // substitutes for current namespace/fencing validation.
      if(retained&&!prepared.head){this.optimisticWal.clear();continue;}
      let maximum=0n;for(const item of result.results)maximum=BigInt("0x"+item.visibility.slice(-16))>maximum?BigInt("0x"+item.visibility.slice(-16)):maximum;
      let committed;
      if(prepared.head&&this.env.NATIVE_WAL_COMMIT!=="false"){
        if(!isObjectStoreAuthority(this.authority.descriptor.mode))throw new Error("CoordinatorMigrationRequired");
        if(Date.now()>=deadline)throw new Error("DeadlineExceeded");
        const native=await trace.span("durable_commit",()=>this.store.commitWal({...(retained?{dependencies}:{}),wal_key:keys.wal,expected_etag:prepared.original?.etag??null,value:encode(prepared.head),publication_key:"__antfly_maintenance/publication",watermark:String(maximum),now_ms:Date.now(),id:crypto.randomUUID(),migration_required:this.env.COORDINATOR_MIGRATION_REQUIRED==="true"},{deadlineMs:deadline,traceId:trace.id}));
        committed=native.applied?native.publication:null;
      }else committed=await trace.span("durable_commit",()=>this.transaction(async tx=>{
        if(Date.now()>=deadline)throw new Error("DeadlineExceeded");
        for(const dependency of dependencies)if(((await tx.get(dependency.key))?encode(await tx.get(dependency.key)):null)!==dependency.value)return null;
        if(!await prepared.commit(tx,(...args)=>this.objectCallInTransaction(...args)))return null;
        return await this.publication.reserve(tx,String(maximum));
      }));
      if(committed){
        if(this.env.OPTIMISTIC_WAL==="true")this.optimisticWal.remember(view,keys.wal,prepared.head);
        trace.publicationId=committed.id;
        if(this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.wal_group",trace_ids:inputs.map(input=>input.__trace_id).filter(Boolean),callers:inputs.length,records:inputs.reduce((n,input)=>n+input.mutations.length,0),native_ms:performance.now()-started,prepare_attempts:attempt+1,physical_r2:physical}));
        trace.emit(this.env.LOG_METRICS==="true");
        return result.results.map((rawItem,i)=>{const {__resident_tail,...item}=rawItem;if(this.env.RESIDENT_READ_STATE==="true")this.servingTail.install(__resident_tail,this.store.state.owner);return profileResult({...item,...(this.env.METADATA_COMMIT_HINTS==="true"?{__metadata_hint:this.store.exportRootHint()}:{}),__publication:i===0?committed:{...committed,enqueue:false}},trace,this.env,{physical,callers:inputs.length,traceIds:inputs.map(v=>v.__trace_id)});});
      }
      this.optimisticWal.clear();
    }
    throw new Error("WalCommitContended");
  }
  placementProbe(){return placementStorageProbe(this.env,"writer",this.ctx.id.jurisdiction??null);}
  async commitNativeWritePlan(inputs,deadline,{trace,compactWal,walWorkingBytes}) {
    const started=performance.now();let refreshing;
    try{
    await trace.span("writer_authority",()=>this.ensureAuthority());
    if(!isObjectStoreAuthority(this.authority.descriptor.mode))throw Error("CoordinatorMigrationRequired");
    const ioBudget={operations:0,bytes:0},physical={};
    const refresh=(budget=ioBudget)=>trace.span("write_refresh",()=>this.transaction(async()=>{},{deadlineMs:deadline,traceId:trace.id,ioBudget:budget}));
    let preparationState;
    if(this.env.NATIVE_WRITE_OVERLAP==="true"&&this.store.state&&!this.store.recovering&&this.store.needsWriteRefresh()){
      preparationState=structuredClone(this.store.state);
      const branch=reserveIoBranch(ioBudget);
      refreshing=refresh(branch.budget).finally(()=>branch.join());refreshing.catch(()=>{});
    }else if(!this.store.state||this.store.recovering||this.store.needsWriteRefresh())await refresh();
    const transport=this.store.dataCache.wrap(edgeCacheForEnv(this.env,{background:promise=>this.ctx.waitUntil(promise),budgetKey:()=>physical,onMetrics:sample=>{for(const[key,value]of Object.entries(sample))physical[key]=(physical[key]??0)+value;}})(instrumentTransport(createR2Transport({database:this.env.DATABASE},{maxPutBytes:4*1024*1024}),physical)),this.env.ANTFLY_INCARNATION,{preserveProtected:this.env.FOREGROUND_CACHE_POLICY==="true"});
    let prepared,prepareAttempts=0,finalizeAttempts=0;
    for(let attempt=0;attempt<3;attempt++){
      if(Date.now()>=deadline)throw Error("DeadlineExceeded");
      if(ioBudget.operations>=1024||ioBudget.bytes>=32*1024*1024)throw Error("CoordinatorIoBudgetExceeded");
      let wave,permit;
      if(!prepared)try{
        prepareAttempts++;
        const request={op:"mutate",indexes_json:this.env.ANTFLY_INDEXES_JSON??"",...(this.env.WAL_DEFERRED_INDEXES==="true"?{wal_deferred_indexes:true}:{}),...(this.env.WAL_PACKED_PAGES==="true"?{wal_packed_pages:true}:{}),...(this.env.RESIDENT_READ_STATE==="true"?{resident_read_state:true}:{}),...(this.env.NATIVE_READ_STATE==="true"?{native_read_state:true}:{}),...(this.env.WAL_DOCUMENT_INDEX==="true"?{wal_document_index:true}:{}),namespace:this.env.ANTFLY_INCARNATION,bucket:"database",prefix:"antfly",wal_inline_tail:this.env.WAL_INLINE_TAIL==="true",working_set_bytes:walWorkingBytes,native_write_plan:{...(this.store.rootBackend!=="journal"?{metadata_backend:this.store.rootBackend}:{}),state:structuredClone(attempt===0&&preparationState?preparationState:this.store.state),metadata_namespace:this.store.namespace,reservation_id:crypto.randomUUID()},mutation_groups:inputs.map(input=>({mutations:input.mutations,operation_id:input.operation_id,timestamp_ns:input.timestamp_ns??"0"}))};
        const options=()=>({transport,storageScope:this.env.DATABASE,kernelVariant:compactWal?"compact":"full",memoryReservationBytes:(compactWal?16:32)*1024*1024,fairKey:this.env.ANTFLY_INCARNATION,priority:"interactive",deadlineMs:deadline,maxOperations:1024-ioBudget.operations,maxTransferBytes:32*1024*1024-ioBudget.bytes,onStage:sample=>trace.stage(sample),onMetrics:sample=>{ioBudget.operations+=sample.operations;ioBudget.bytes+=sample.transferred_bytes;if(this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.wal_prepare",trace_id:trace.id,native_write_plan:true,...sample,physical}));}});
        if(this.env.NATIVE_WRITE_READ_AHEAD==="true")permit=readAheadBudgetFor(buildKernel,Math.min(4,buildKernel.slots.length)).tryAcquire(this.env.ANTFLY_INCARNATION);
        if(permit){
          permit.start();
          const plan=await trace.span("native_wal_read_plan",()=>buildKernel.request({...request,native_write_read_ahead:true,mutation_groups:[]},options()));
          wave=await trace.span("native_wal_read_wave",()=>immutableReadWave(transport,plan.reads,{deadlineMs:deadline,reserve:(operations,bytes)=>{if(ioBudget.operations+operations>=1024||ioBudget.bytes+bytes>=32*1024*1024)throw Error("CoordinatorIoBudgetExceeded");ioBudget.operations+=operations;ioBudget.bytes+=bytes;}}));
        }
        prepared=await trace.span("native_wal_plan",()=>buildKernel.request(request,{...options(),transport:wave?.transport??transport}));
      }
      catch(error){if(error?.message!=="FileNotFound")throw error;if(refreshing)await refreshing;await refresh();continue;}
      finally{wave?.close();permit?.();}
      if(refreshing)await refreshing;
      if(!prepared.__write_plan||!Array.isArray(prepared.results)||prepared.results.length!==inputs.length)throw Error("NativeWritePlanRequired");
      // Authority refreshes do not invalidate immutable preparation. The native
      // finalizer rechecks WAL/head/GC dependencies against the refreshed root;
      // only a semantic dependency conflict requires rebuilding the plan.
      let committed;finalizeAttempts++;
      try{committed=await trace.span("native_wal_finalize",()=>this.store.commitWal({...prepared.__write_plan,migration_required:this.env.COORDINATOR_MIGRATION_REQUIRED==="true"},{deadlineMs:deadline,traceId:trace.id,nativePlan:true,ioBudget}));}
      catch(error){if(!["PreconditionFailed","ImmutableLogRotationRequired","ImmutableLogProofExpired"].includes(error?.message))throw error;await refresh();continue;}
      if(!committed.applied){prepared=null;await refresh();continue;}
      trace.publicationId=committed.publication.id;
      if(this.env.LOG_METRICS==="true")console.log(JSON.stringify({event:"antfly.wal_group",trace_id:trace.id,trace_ids:inputs.map(input=>input.__trace_id).filter(Boolean),callers:inputs.length,records:inputs.reduce((n,input)=>n+input.mutations.length,0),native_ms:performance.now()-started,native_write_plan:true,prepare_attempts:prepareAttempts,finalize_attempts:finalizeAttempts,operations:ioBudget.operations,transferred_bytes:ioBudget.bytes,physical_r2:physical}));
      return prepared.results.map((rawItem,i)=>{const {__resident_tail,...item}=rawItem;if(this.env.RESIDENT_READ_STATE==="true")this.servingTail.install(__resident_tail,this.store.state.owner);return profileResult({...item,...(this.env.METADATA_COMMIT_HINTS==="true"?{__metadata_hint:this.store.exportRootHint()}:{}),__publication:i===0?committed.publication:{...committed.publication,enqueue:false}},trace,this.env,{physical,callers:inputs.length,traceIds:inputs.map(v=>v.__trace_id)});});
    }
    throw Error("WalCommitContended");
    }finally{if(refreshing)await Promise.allSettled([refreshing]);trace.emit(this.env.LOG_METRICS==="true");}
  }
  pruneEmbeddingCheckpointMetadata(namespace, today) {
    if (namespace !== this.env.ANTFLY_INCARNATION || !Number.isSafeInteger(today) || today < 0) throw new Error("InvalidEmbeddingCheckpointSweep");
    return this.transaction(async tx => {
      const stateKey = `__antfly_embedding_gc/${namespace}`, state = await tx.get(stateKey) ?? {};
      const prefix = `antfly/progress/${namespace}/EMBEDDING_CACHE/`;
      const entries = [...await tx.list({prefix, startAfter: state.metadata_cursor, limit: 128})];
      for (const [key] of entries) {const day = key.slice(prefix.length).split("/")[0]; if (/^[a-f0-9]{8}$/.test(day) && parseInt(day,16)+1 < today) tx.delete(key);}
      state.metadata_cursor = entries.length === 128 ? entries.at(-1)[0] : undefined; tx.put(stateKey, state); return state.payload_cursor ?? null;
    });
  }
  saveEmbeddingCheckpointCursor(namespace, expected, next) {
    return this.transaction(async tx => {const key = `__antfly_embedding_gc/${namespace}`, state = await tx.get(key) ?? {}; if ((state.payload_cursor ?? null) !== expected) return false; state.payload_cursor = next; tx.put(key,state); return true;});
  }
}
