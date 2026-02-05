// Design a Rate Limiter for a public API platform
// q1. should there be strict rate limiting or soft rate limiting?
// ans1. hard limiting
//  q2 what parameter needs to be rate limited?
/// ans2. ip address

/*

full problem statement:

"We need to design a distributed rate limiting system for a public API platform.
The system should apply rate limits based on API key and endpoint, with IP-based limits as an additional abuse-prevention layer.
Free users should be enforced with hard limits, while paid users should have soft limits allowing short bursts.
The system should support traffic of up to 100K requests per second across ~1 million API keys, with a latency budget under 10 ms for rate-limit checks.
In case the rate limiter is unavailable, the system should fail-close for free users and fail-open for paid users.
Approximate rate limiting accuracy is acceptable.”

1. where does rate limiting happen?
ans: 
2. main components of the system?
ans: redis and eks


*/
#include <bits/stdc++.h>
using namespace std;



int32_t main()
{
    
    return 0;
}