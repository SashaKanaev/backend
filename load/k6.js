import http from 'k6/http';
import { Rate } from 'k6/metrics';
const good = new Rate('available');
const fast = new Rate('within_latency');
const rate = Number(__ENV.RATE || 20);
export const options = {
  scenarios: {predict:{executor:'constant-arrival-rate', rate, timeUnit:'1s',
    duration:__ENV.DURATION || '30s', preAllocatedVUs:Math.max(20,Math.ceil(rate*.6)), maxVUs:Math.max(60,rate*2)}},
  summaryTrendStats:['med','p(95)','p(99)','max'],
  thresholds:{available:['rate>=0.995'],within_latency:['rate>=0.95'],dropped_iterations:['count==0']},
};
export default function(){
  const item = 100001 + Math.floor(Math.random()*1000);
  const r = http.post((__ENV.BASE_URL || 'http://127.0.0.1:8000')+'/simple_predict?item_id='+item,null,
    {tags:{name:'POST /simple_predict'}});
  good.add(r.status>0 && r.status<500);
  fast.add(r.status>0 && r.timings.duration<=400);
}
